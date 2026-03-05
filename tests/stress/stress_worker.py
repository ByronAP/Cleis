#!/usr/bin/env python3
"""Cleis stress test worker — exercises every API permutation under extreme load.

Each worker runs as an independent process, hammering the server with randomized
operation sequences drawn from the full API surface. Designed to push the server
to its absolute limits: RAM exhaustion, connection saturation, massive payloads.

Usage (called by run_stress.py, not directly):
    python stress_worker.py --worker-id 0 --host 127.0.0.1 --port 6380 \
        --duration 60 --value-size 1048576 --phase all
"""

import argparse
import json
import os
import random
import string
import struct
import sys
import time
import traceback
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Dict, List, Optional

# Add the python client to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "..", "clients", "python"))

from cleis.client import CleisClient, Transport, GetResponse, QueryResponse, Transaction


# ═══════════════════════════════════════════════════════════════════════════════
# Configuration
# ═══════════════════════════════════════════════════════════════════════════════

@dataclass
class StressConfig:
    worker_id: int = 0
    host: str = "127.0.0.1"
    port: int = 6380
    duration: int = 60           # seconds
    phase: str = "all"           # all | flood | oom | permute | txn_storm | batch_bomb | conn_churn
    min_value_size: int = 64     # bytes
    max_value_size: int = 1048576  # 1 MB — big enough to eat RAM fast
    mega_value_size: int = 16 * 1024 * 1024  # 16 MB — for OOM phase
    batch_size_max: int = 500    # MSET/MGET batch ceiling
    key_space: int = 1_000_000   # unique keys per worker
    reconnect_interval: int = 0  # 0 = no reconnect cycling
    no_tls: bool = False


# ═══════════════════════════════════════════════════════════════════════════════
# Metrics
# ═══════════════════════════════════════════════════════════════════════════════

# Server-side rejections that indicate CORRECT memory pressure handling
SERVER_REJECTION_ERRORS = ("ServerError",)

# Expected errors during stress testing — these are normal and not failures
# ServerError: server correctly rejected a write (OOM, auth, etc.)
EXPECTED_ERRORS = {
    "ServerError",       # OOM rejection, auth rejection, etc.
    "ConnectionRefusedError",  # Brief window during container restart
    "SSLEOFError",       # TLS connection reset during heavy pressure
    "ConnectionResetError",    # TCP reset during heavy pressure
    "ConnectionAbortedError",  # TCP abort during heavy pressure
    "TimeoutError",      # Slow response under extreme pressure
    "BrokenPipeError",   # Write to closed connection
    "EOFError",          # Connection closed mid-read
    "SSLError",          # TLS negotiation failure under pressure
    "ServerDied",        # Synthetic — connection error threshold hit
}

# Anything NOT in EXPECTED_ERRORS is an unexpected failure
# Examples: ProtocolError (wire format bug), OSError (system issue)

class Metrics:
    def __init__(self):
        self.ops: Dict[str, int] = defaultdict(int)
        self.errors: Dict[str, int] = defaultdict(int)
        self.rejections: Dict[str, int] = defaultdict(int)
        self.expected_errors: Dict[str, int] = defaultdict(int)
        self.unexpected_errors: Dict[str, int] = defaultdict(int)
        self.latencies: Dict[str, List[float]] = defaultdict(list)
        self.bytes_written: int = 0
        self.bytes_read: int = 0
        self.total_ops: int = 0
        self.total_errors: int = 0
        self.total_rejections: int = 0
        self.total_expected_errors: int = 0
        self.total_unexpected_errors: int = 0
        self.start_time: float = 0.0
        self.end_time: float = 0.0

    def record(self, op: str, latency_us: float, success: bool, error_type: str = "", data_bytes: int = 0):
        self.ops[op] += 1
        self.total_ops += 1
        self.latencies[op].append(latency_us)
        if not success:
            err = error_type or "Unknown"
            self.errors[err] += 1
            self.total_errors += 1
            if err in SERVER_REJECTION_ERRORS:
                self.rejections[err] += 1
                self.total_rejections += 1
            if err in EXPECTED_ERRORS:
                self.expected_errors[err] += 1
                self.total_expected_errors += 1
            else:
                self.unexpected_errors[err] += 1
                self.total_unexpected_errors += 1
        self.bytes_written += data_bytes

    def to_json(self, worker_id: int) -> dict:
        elapsed = max(self.end_time - self.start_time, 0.001)
        lat_summary = {}
        for op, lats in self.latencies.items():
            if not lats:
                continue
            lats.sort()
            n = len(lats)
            lat_summary[op] = {
                "count": n,
                "p50_us": int(lats[n // 2]),
                "p95_us": int(lats[int(n * 0.95)]),
                "p99_us": int(lats[int(n * 0.99)]),
                "max_us": int(lats[-1]),
            }
        return {
            "worker_id": worker_id,
            "elapsed_seconds": round(elapsed, 2),
            "total_ops": self.total_ops,
            "total_errors": self.total_errors,
            "total_rejections": self.total_rejections,
            "total_expected_errors": self.total_expected_errors,
            "total_unexpected_errors": self.total_unexpected_errors,
            "error_rate_pct": round(self.total_errors / max(self.total_ops, 1) * 100, 2),
            "rejection_rate_pct": round(self.total_rejections / max(self.total_ops, 1) * 100, 2),
            "throughput_ops_sec": round(self.total_ops / elapsed, 1),
            "bytes_written": self.bytes_written,
            "bytes_written_mb": round(self.bytes_written / (1024 * 1024), 2),
            "ops_breakdown": dict(self.ops),
            "error_breakdown": dict(self.errors),
            "rejection_breakdown": dict(self.rejections),
            "expected_error_breakdown": dict(self.expected_errors),
            "unexpected_error_breakdown": dict(self.unexpected_errors),
            "latencies": lat_summary,
        }


# ═══════════════════════════════════════════════════════════════════════════════
# Helpers
# ═══════════════════════════════════════════════════════════════════════════════

def random_key(cfg: StressConfig, prefix: str = "stress") -> str:
    return f"{prefix}:w{cfg.worker_id}:{random.randint(0, cfg.key_space)}"

def random_value(size: int) -> bytes:
    """Generate random bytes of the given size."""
    return os.urandom(size)

def random_value_size(cfg: StressConfig) -> int:
    """Pick a random value size with heavy tail."""
    r = random.random()
    if r < 0.5:
        return random.randint(cfg.min_value_size, 256)
    elif r < 0.8:
        return random.randint(256, 4096)
    elif r < 0.95:
        return random.randint(4096, 65536)
    else:
        return random.randint(65536, cfg.max_value_size)

# Connection-level errors that mean the server is dead/unreachable
CONNECTION_ERRORS = (
    "SSLEOFError", "ConnectionResetError", "ConnectionRefusedError",
    "BrokenPipeError", "ConnectionAbortedError", "OSError", "TimeoutError",
    "SSLError", "ProtocolError", "EOFError",
)


def timed(fn):
    """Execute fn, return (result, latency_us, error_str_or_None)."""
    t0 = time.perf_counter()
    try:
        result = fn()
        elapsed = (time.perf_counter() - t0) * 1_000_000
        return result, elapsed, None
    except Exception as e:
        elapsed = (time.perf_counter() - t0) * 1_000_000
        return None, elapsed, type(e).__name__


def is_connection_error(err: str) -> bool:
    """Check if an error type represents a dead/unreachable server."""
    return err in CONNECTION_ERRORS


def make_client(cfg: StressConfig) -> CleisClient:
    c = CleisClient(host=cfg.host, port=cfg.port, use_tls=not cfg.no_tls, verify_cert=False, timeout=30.0)
    c.connect()
    return c


def reconnect_with_backoff(cfg: StressConfig, metrics: Metrics, deadline: float, max_wait: float = 8.0) -> CleisClient:
    """Try to reconnect with exponential backoff. Returns new client or None if deadline passed."""
    wait = 1.0
    while time.time() < deadline:
        try:
            client = make_client(cfg)
            log(f"  ✓ Reconnected after server recovery")
            return client
        except Exception:
            metrics.record("RECONNECT_ATTEMPT", 0, False, "ConnectionRefusedError")
            if time.time() + wait >= deadline:
                return None
            log(f"  ⏳ Server down, retrying in {wait:.0f}s...")
            time.sleep(wait)
            wait = min(wait * 2, max_wait)
    return None


# ═══════════════════════════════════════════════════════════════════════════════
# Phase: PERMUTE — Every API call permutation with random options
# ═══════════════════════════════════════════════════════════════════════════════

def phase_permute(client: CleisClient, cfg: StressConfig, metrics: Metrics, deadline: float):
    """Randomly exercises every single API call with every option combo."""

    set_options = [
        {},
        {"ttl_seconds": 1},
        {"ttl_seconds": 5},
        {"ttl_seconds": 60},
        {"if_not_exists": True},
        {"if_not_exists": True, "ttl_seconds": 5},
        {"sync_ack": True},
        {"sync_ack": True, "ttl_seconds": 10},
        {"sync_ack": True, "if_not_exists": True},
        {"sync_ack": True, "if_not_exists": True, "ttl_seconds": 30},
    ]

    delete_options = [
        {},
        {"sync_ack": True},
    ]

    cql_queries = [
        "SELECT * WHERE key STARTS WITH 'stress:' LIMIT 10",
        "SELECT * WHERE key STARTS WITH 'stress:' LIMIT 100",
        "SELECT * WHERE key STARTS WITH 'stress:' LIMIT 1000",
    ]

    ops = [
        "SET", "SET", "SET",  # weight writes heavier
        "GET", "GET",
        "DELETE",
        "EXISTS",
        "MSET",
        "MGET",
        "TXN_COMMIT",
        "TXN_ABORT",
        "TXN_DELETE",
        "QUERY",
        "SUBSCRIBE",
        "PING",
        "INFO",
        "CLUSTER_INFO",
        "AUTH",
    ]

    consecutive_conn_errors = 0
    while time.time() < deadline:
        op = random.choice(ops)
        try:
            _execute_op(client, cfg, metrics, op, set_options, delete_options, cql_queries)
            consecutive_conn_errors = 0
        except Exception as e:
            err_name = type(e).__name__
            metrics.record(op, 0, False, err_name)
            if is_connection_error(err_name):
                consecutive_conn_errors += 1
                if consecutive_conn_errors >= 3:
                    metrics.record("SERVER_CRASH", 0, False, "ServerDied")
                    client = reconnect_with_backoff(cfg, metrics, deadline)
                    if client is None:
                        return
                    consecutive_conn_errors = 0


def _execute_op(client, cfg, metrics, op, set_options, delete_options, cql_queries):
    key = random_key(cfg)

    if op == "SET":
        opts = random.choice(set_options)
        vsize = random_value_size(cfg)
        val = random_value(vsize)
        _, lat, err = timed(lambda: client.set(key, val, **opts))
        metrics.record("SET", lat, err is None, err or "", vsize)

    elif op == "GET":
        _, lat, err = timed(lambda: client.get(key))
        metrics.record("GET", lat, err is None, err or "")

    elif op == "DELETE":
        opts = random.choice(delete_options)
        _, lat, err = timed(lambda: client.delete(key, **opts))
        metrics.record("DELETE", lat, err is None, err or "")

    elif op == "EXISTS":
        _, lat, err = timed(lambda: client.exists(key))
        metrics.record("EXISTS", lat, err is None, err or "")

    elif op == "MSET":
        batch_size = random.choice([5, 10, 50, 100, 200, 500])
        entries = {}
        total_bytes = 0
        for i in range(batch_size):
            k = random_key(cfg, "stress:batch")
            v = random_value(random.randint(64, 1024))
            entries[k] = v
            total_bytes += len(v)
        _, lat, err = timed(lambda: client.mset(entries))
        metrics.record("MSET", lat, err is None, err or "", total_bytes)

    elif op == "MGET":
        batch_size = random.choice([5, 10, 50, 100, 200, 500])
        keys = [random_key(cfg, "stress:batch") for _ in range(batch_size)]
        _, lat, err = timed(lambda: client.mget(keys))
        metrics.record("MGET", lat, err is None, err or "")

    elif op == "TXN_COMMIT":
        def do_txn():
            txn = client.begin()
            for _ in range(random.randint(1, 10)):
                txn.set(random_key(cfg, "stress:txn"), random_value(random.randint(64, 4096)))
            for _ in range(random.randint(0, 3)):
                txn.get(random_key(cfg, "stress:txn"))
            txn.commit()
        _, lat, err = timed(do_txn)
        metrics.record("TXN_COMMIT", lat, err is None, err or "")

    elif op == "TXN_ABORT":
        def do_txn_abort():
            txn = client.begin()
            txn.set(random_key(cfg, "stress:txn"), random_value(256))
            txn.abort()
        _, lat, err = timed(do_txn_abort)
        metrics.record("TXN_ABORT", lat, err is None, err or "")

    elif op == "TXN_DELETE":
        def do_txn_delete():
            txn = client.begin()
            txn.delete(random_key(cfg, "stress:txn"))
            txn.commit()
        _, lat, err = timed(do_txn_delete)
        metrics.record("TXN_DELETE", lat, err is None, err or "")

    elif op == "QUERY":
        cql = random.choice(cql_queries)
        _, lat, err = timed(lambda: client.query(cql))
        metrics.record("QUERY", lat, err is None, err or "")

    elif op == "SUBSCRIBE":
        _, lat, err = timed(lambda: client.subscribe("SELECT * FROM stress:sub LIMIT 5"))
        metrics.record("SUBSCRIBE", lat, err is None, err or "")

    elif op == "PING":
        _, lat, err = timed(lambda: client.ping())
        metrics.record("PING", lat, err is None, err or "")

    elif op == "INFO":
        _, lat, err = timed(lambda: client.info())
        metrics.record("INFO", lat, err is None, err or "")

    elif op == "CLUSTER_INFO":
        _, lat, err = timed(lambda: client.cluster_info())
        metrics.record("CLUSTER_INFO", lat, err is None, err or "")

    elif op == "AUTH":
        _, lat, err = timed(lambda: client.auth("admin", "stress_test"))
        metrics.record("AUTH", lat, err is None, err or "")


# ═══════════════════════════════════════════════════════════════════════════════
# Phase: FLOOD — Maximum write throughput, fill as much data as possible
# ═══════════════════════════════════════════════════════════════════════════════

def phase_flood(client: CleisClient, cfg: StressConfig, metrics: Metrics, deadline: float):
    """Flood the server with writes of escalating size to maximise data ingestion."""
    i = 0
    consecutive_conn_errors = 0
    while time.time() < deadline:
        # Escalating value sizes: start small, ramp up to 1MB
        progress = min((time.time() - metrics.start_time) / max(cfg.duration, 1), 1.0)
        if progress < 0.3:
            vsize = random.randint(256, 4096)
        elif progress < 0.6:
            vsize = random.randint(4096, 65536)
        elif progress < 0.8:
            vsize = random.randint(65536, 262144)
        else:
            vsize = random.randint(262144, cfg.max_value_size)

        key = f"flood:w{cfg.worker_id}:{i}"
        val = random_value(vsize)
        _, lat, err = timed(lambda: client.set(key, val))
        metrics.record("FLOOD_SET", lat, err is None, err or "", vsize)

        if err and is_connection_error(err):
            consecutive_conn_errors += 1
            if consecutive_conn_errors >= 3:
                metrics.record("SERVER_CRASH", 0, False, "ServerDied")
                client = reconnect_with_backoff(cfg, metrics, deadline)
                if client is None:
                    return
                consecutive_conn_errors = 0
            continue
        consecutive_conn_errors = 0

        # Also do batch floods periodically
        if i % 50 == 0:
            batch_size = random.randint(10, 100)
            entries = {f"flood:batch:w{cfg.worker_id}:{i}:{j}": random_value(random.randint(256, 2048))
                       for j in range(batch_size)}
            total_b = sum(len(v) for v in entries.values())
            _, lat, err = timed(lambda: client.mset(entries))
            metrics.record("FLOOD_MSET", lat, err is None, err or "", total_b)

        i += 1


# ═══════════════════════════════════════════════════════════════════════════════
# Phase: OOM — Deliberately try to exhaust server RAM
# ═══════════════════════════════════════════════════════════════════════════════

def phase_oom(client: CleisClient, cfg: StressConfig, metrics: Metrics, deadline: float):
    """Write increasingly massive values to push the server towards OOM.
    
    Strategy:
    1. First wave: fill with 1MB values (fast key accumulation)
    2. Second wave: 4MB values 
    3. Third wave: 16MB mega values
    4. Continuous: never delete, never expire, just accumulate
    """
    wave = 0
    i = 0
    sizes = [
        (1 * 1024 * 1024, "1MB"),
        (4 * 1024 * 1024, "4MB"),
        (cfg.mega_value_size, "16MB"),
    ]
    
    consecutive_conn_errors = 0
    while time.time() < deadline:
        elapsed = time.time() - metrics.start_time
        duration = cfg.duration
        
        if elapsed < duration * 0.4:
            vsize, label = sizes[0]
        elif elapsed < duration * 0.7:
            vsize, label = sizes[1]
        else:
            vsize, label = sizes[2]

        key = f"oom:w{cfg.worker_id}:{i}"
        val = random_value(vsize)
        _, lat, err = timed(lambda: client.set(key, val))
        metrics.record(f"OOM_SET_{label}", lat, err is None, err or "", vsize)

        if err and is_connection_error(err):
            consecutive_conn_errors += 1
            if consecutive_conn_errors >= 3:
                metrics.record("SERVER_OOM_KILL", 0, False, "ServerDied")
                log(f"  💀 Server appears OOM-killed after {metrics.bytes_written / (1024*1024):.0f} MB written")
                client = reconnect_with_backoff(cfg, metrics, deadline)
                if client is None:
                    return
                consecutive_conn_errors = 0
            i += 1
            continue
        consecutive_conn_errors = 0

        # If the server starts rejecting with ServerError, that's memory pressure
        if err:
            metrics.record(f"OOM_REJECTED_{label}", 0, False, err)

        # Also try MSET with large values to compound pressure
        if i % 10 == 0:
            try:
                entries = {f"oom:batch:w{cfg.worker_id}:{i}:{j}": random_value(vsize // 2)
                           for j in range(5)}
                total_b = sum(len(v) for v in entries.values())
                _, lat, err = timed(lambda: client.mset(entries))
                metrics.record(f"OOM_MSET_{label}", lat, err is None, err or "", total_b)
            except Exception:
                pass

        i += 1


# ═══════════════════════════════════════════════════════════════════════════════
# Phase: TXN_STORM — Massive concurrent transaction stress
# ═══════════════════════════════════════════════════════════════════════════════

def phase_txn_storm(client: CleisClient, cfg: StressConfig, metrics: Metrics, deadline: float):
    """Hammer transaction paths: rapid begin/commit/abort cycles, large write sets,
    conflicting keys, nested reads, cross-key atomicity checks."""
    i = 0
    consecutive_conn_errors = 0
    while time.time() < deadline:
        scenario = random.choice([
            "rapid_commit", "rapid_abort", "big_writeset",
            "read_heavy_txn", "conflict_prone", "timeout_txn",
        ])

        if scenario == "rapid_commit":
            def do():
                txn = client.begin()
                txn.set(random_key(cfg, "txn:rapid"), random_value(256))
                txn.commit()
            _, lat, err = timed(do)
            metrics.record("TXN_RAPID_COMMIT", lat, err is None, err or "")

        elif scenario == "rapid_abort":
            def do():
                txn = client.begin()
                txn.set(random_key(cfg, "txn:rapid"), random_value(256))
                txn.abort()
            _, lat, err = timed(do)
            metrics.record("TXN_RAPID_ABORT", lat, err is None, err or "")

        elif scenario == "big_writeset":
            def do():
                txn = client.begin()
                for _ in range(random.randint(20, 100)):
                    txn.set(random_key(cfg, "txn:big"), random_value(random.randint(256, 4096)))
                txn.commit()
            _, lat, err = timed(do)
            metrics.record("TXN_BIG_WRITESET", lat, err is None, err or "")

        elif scenario == "read_heavy_txn":
            def do():
                txn = client.begin()
                for _ in range(random.randint(10, 50)):
                    txn.get(random_key(cfg, "txn:big"))
                txn.set(random_key(cfg, "txn:read"), random_value(128))
                txn.commit()
            _, lat, err = timed(do)
            metrics.record("TXN_READ_HEAVY", lat, err is None, err or "")

        elif scenario == "conflict_prone":
            # Use a tiny key space to force conflicts
            def do():
                txn = client.begin()
                conflict_key = f"txn:conflict:{random.randint(0, 10)}"
                txn.get(conflict_key)
                txn.set(conflict_key, random_value(256))
                txn.commit()
            _, lat, err = timed(do)
            metrics.record("TXN_CONFLICT", lat, err is None, err or "")

        elif scenario == "timeout_txn":
            def do():
                txn = client.begin(timeout_ms=random.choice([100, 500, 1000, 5000]))
                txn.set(random_key(cfg, "txn:timeout"), random_value(512))
                txn.commit()
            _, lat, err = timed(do)
            metrics.record("TXN_TIMEOUT", lat, err is None, err or "")

        # Handle connection-level errors with reconnect
        if err and is_connection_error(err):
            consecutive_conn_errors += 1
            if consecutive_conn_errors >= 3:
                metrics.record("SERVER_CRASH", 0, False, "ServerDied")
                client = reconnect_with_backoff(cfg, metrics, deadline)
                if client is None:
                    return
                consecutive_conn_errors = 0
        else:
            consecutive_conn_errors = 0

        i += 1


# ═══════════════════════════════════════════════════════════════════════════════
# Phase: BATCH_BOMB — Massive batch operations
# ═══════════════════════════════════════════════════════════════════════════════

def phase_batch_bomb(client: CleisClient, cfg: StressConfig, metrics: Metrics, deadline: float):
    """Hammer MSET/MGET with escalating batch sizes."""
    i = 0
    consecutive_conn_errors = 0
    while time.time() < deadline:
        batch_size = random.choice([50, 100, 200, 500, cfg.batch_size_max])
        val_size = random.choice([128, 512, 2048, 8192])

        # MSET bomb
        entries = {}
        total_bytes = 0
        for j in range(batch_size):
            k = f"batch:w{cfg.worker_id}:{i}:{j}"
            v = random_value(val_size)
            entries[k] = v
            total_bytes += val_size
        _, lat, err = timed(lambda: client.mset(entries))
        metrics.record(f"BATCH_MSET_{batch_size}", lat, err is None, err or "", total_bytes)

        if err and is_connection_error(err):
            consecutive_conn_errors += 1
            if consecutive_conn_errors >= 3:
                metrics.record("SERVER_CRASH", 0, False, "ServerDied")
                client = reconnect_with_backoff(cfg, metrics, deadline)
                if client is None:
                    return
                consecutive_conn_errors = 0
            i += 1
            continue
        consecutive_conn_errors = 0

        # MGET bomb (read back what we just wrote + some misses)
        keys = list(entries.keys())
        keys.extend([f"batch:miss:{random.randint(0, 999999)}" for _ in range(batch_size // 5)])
        random.shuffle(keys)
        _, lat, err = timed(lambda: client.mget(keys))
        metrics.record(f"BATCH_MGET_{batch_size}", lat, err is None, err or "")

        i += 1


# ═══════════════════════════════════════════════════════════════════════════════
# Phase: CONN_CHURN — Rapid connection open/close cycling
# ═══════════════════════════════════════════════════════════════════════════════

def phase_conn_churn(client: CleisClient, cfg: StressConfig, metrics: Metrics, deadline: float):
    """Rapidly open and close connections to stress TLS handshake and connection tracking."""
    while time.time() < deadline:
        def do_churn():
            c = make_client(cfg)
            # Do a few ops on the fresh connection
            c.ping()
            c.set(random_key(cfg, "churn"), random_value(128))
            c.get(random_key(cfg, "churn"))
            c.info()
            c.close()
        _, lat, err = timed(do_churn)
        metrics.record("CONN_CHURN", lat, err is None, err or "")

        # Also try rapid-fire short connections
        for _ in range(5):
            def do_quick():
                c = make_client(cfg)
                c.ping()
                c.close()
            _, lat, err = timed(do_quick)
            metrics.record("CONN_QUICK", lat, err is None, err or "")


# ═══════════════════════════════════════════════════════════════════════════════
# Phase: ALL — Run everything in rotation
# ═══════════════════════════════════════════════════════════════════════════════

def phase_all(client: CleisClient, cfg: StressConfig, metrics: Metrics, deadline: float):
    """Rotate through all phases, giving each a slice of the total duration."""
    total = cfg.duration
    phases = [
        ("permute", phase_permute, 0.25),
        ("flood", phase_flood, 0.25),
        ("oom", phase_oom, 0.20),
        ("txn_storm", phase_txn_storm, 0.15),
        ("batch_bomb", phase_batch_bomb, 0.10),
        ("conn_churn", phase_conn_churn, 0.05),
    ]

    elapsed_so_far = 0.0
    for name, fn, fraction in phases:
        if time.time() >= deadline:
            break
        phase_duration = total * fraction
        phase_deadline = min(time.time() + phase_duration, deadline)
        log(f"  → Phase: {name} ({phase_duration:.0f}s)")
        try:
            if name == "conn_churn":
                fn(client, cfg, metrics, phase_deadline)
            else:
                fn(client, cfg, metrics, phase_deadline)
        except Exception as e:
            log(f"  ⚠ Phase {name} crashed: {e}")
            # Reconnect and continue
            try:
                client.close()
            except:
                pass
            try:
                client = make_client(cfg)
            except Exception as e2:
                log(f"  ✗ Reconnect failed: {e2}, waiting 2s...")
                time.sleep(2)
                try:
                    client = make_client(cfg)
                except:
                    log(f"  ✗ Reconnect failed again, aborting remaining phases")
                    break


# ═══════════════════════════════════════════════════════════════════════════════
# Main
# ═══════════════════════════════════════════════════════════════════════════════

PHASES = {
    "all": phase_all,
    "permute": phase_permute,
    "flood": phase_flood,
    "oom": phase_oom,
    "txn_storm": phase_txn_storm,
    "batch_bomb": phase_batch_bomb,
    "conn_churn": phase_conn_churn,
}


def log(msg: str):
    """Stderr logging (stdout is reserved for JSON results)."""
    print(msg, file=sys.stderr, flush=True)


def main():
    parser = argparse.ArgumentParser(description="Cleis stress test worker")
    parser.add_argument("--worker-id", type=int, default=0)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6380)
    parser.add_argument("--duration", type=int, default=60)
    parser.add_argument("--phase", default="all", choices=list(PHASES.keys()))
    parser.add_argument("--min-value-size", type=int, default=64)
    parser.add_argument("--max-value-size", type=int, default=1048576)
    parser.add_argument("--mega-value-size", type=int, default=16 * 1024 * 1024)
    parser.add_argument("--batch-size-max", type=int, default=500)
    parser.add_argument("--key-space", type=int, default=1_000_000)
    parser.add_argument("--no-tls", action="store_true")
    args = parser.parse_args()

    cfg = StressConfig(
        worker_id=args.worker_id,
        host=args.host,
        port=args.port,
        duration=args.duration,
        phase=args.phase,
        min_value_size=args.min_value_size,
        max_value_size=args.max_value_size,
        mega_value_size=args.mega_value_size,
        batch_size_max=args.batch_size_max,
        key_space=args.key_space,
        no_tls=args.no_tls,
    )

    log(f"[Worker {cfg.worker_id}] Starting phase={cfg.phase} duration={cfg.duration}s "
        f"target={cfg.host}:{cfg.port}")

    metrics = Metrics()
    metrics.start_time = time.time()
    deadline = metrics.start_time + cfg.duration

    # Connect
    try:
        client = make_client(cfg)
    except Exception as e:
        log(f"[Worker {cfg.worker_id}] ✗ Failed to connect: {e}")
        metrics.end_time = time.time()
        print(json.dumps(metrics.to_json(cfg.worker_id)))
        sys.exit(1)

    # Run selected phase
    phase_fn = PHASES[cfg.phase]
    try:
        phase_fn(client, cfg, metrics, deadline)
    except Exception as e:
        log(f"[Worker {cfg.worker_id}] ✗ Phase {cfg.phase} crashed: {e}")
        traceback.print_exc(file=sys.stderr)
    finally:
        try:
            client.close()
        except:
            pass

    metrics.end_time = time.time()
    result = metrics.to_json(cfg.worker_id)
    rej_msg = f", {result['total_rejections']} rejections ({result['rejection_rate_pct']}%)" if result['total_rejections'] else ""
    log(f"[Worker {cfg.worker_id}] Done: {result['total_ops']} ops, "
        f"{result['total_errors']} errors ({result['error_rate_pct']}%){rej_msg}, "
        f"{result['bytes_written_mb']} MB written, "
        f"{result['throughput_ops_sec']} ops/sec")

    # JSON to stdout for the orchestrator
    print(json.dumps(result))


if __name__ == "__main__":
    main()
