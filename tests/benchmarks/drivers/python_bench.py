#!/usr/bin/env python3
"""
Python benchmark driver for Cleis.

Reads benchmark config from stdin, runs SET/GET/mixed/txn benchmarks,
reports ops/sec and latency percentiles to stdout as JSON.
"""

import json
import os
import signal
import statistics
import sys
import time

sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parents[3] / "clients" / "python"))

from cleis.client import CleisClient, Transport, TxnExecOp  # noqa: E402

PER_OP_TIMEOUT_S = 10       # 10s per operation max
MAX_CONSECUTIVE_ERRORS = 50 # abort benchmark after 50 consecutive errors


def run_bench(client: CleisClient, name: str, ops: int, value_size: int) -> dict:
    """Run a single benchmark and return metrics."""
    value = os.urandom(value_size)
    latencies = []
    errors = 0
    consecutive_errors = 0

    if name == "set":
        for i in range(ops):
            if consecutive_errors >= MAX_CONSECUTIVE_ERRORS:
                break
            key = f"bench:py:set:{i}"
            t0 = time.perf_counter()
            try:
                client.set(key, value)
                latencies.append((time.perf_counter() - t0) * 1_000_000)
                consecutive_errors = 0
            except Exception as e:
                errors += 1
                consecutive_errors += 1
                if errors <= 3:
                    print(f"[bench] SET error #{errors}: {e}", file=sys.stderr)

    elif name == "get":
        # Pre-populate (ignore errors during preload)
        for i in range(min(ops, 10000)):
            try:
                client.set(f"bench:py:get:{i}", value)
            except Exception:
                pass
        for i in range(ops):
            if consecutive_errors >= MAX_CONSECUTIVE_ERRORS:
                break
            key = f"bench:py:get:{i % 10000}"
            t0 = time.perf_counter()
            try:
                client.get(key)
                latencies.append((time.perf_counter() - t0) * 1_000_000)
                consecutive_errors = 0
            except Exception as e:
                errors += 1
                consecutive_errors += 1
                if errors <= 3:
                    print(f"[bench] GET error #{errors}: {e}", file=sys.stderr)

    elif name == "mixed":
        # 50% SET, 50% GET
        for i in range(min(ops, 10000)):
            try:
                client.set(f"bench:py:mix:{i}", value)
            except Exception:
                pass
        for i in range(ops):
            if consecutive_errors >= MAX_CONSECUTIVE_ERRORS:
                break
            key = f"bench:py:mix:{i % 10000}"
            t0 = time.perf_counter()
            try:
                if i % 2 == 0:
                    client.set(key, value)
                else:
                    client.get(key)
                latencies.append((time.perf_counter() - t0) * 1_000_000)
                consecutive_errors = 0
            except Exception as e:
                errors += 1
                consecutive_errors += 1
                if errors <= 3:
                    print(f"[bench] MIXED error #{errors}: {e}", file=sys.stderr)

    elif name == "txn_commit":
        for i in range(ops):
            if consecutive_errors >= MAX_CONSECUTIVE_ERRORS:
                break
            t0 = time.perf_counter()
            try:
                txn = client.begin()
                txn.set(f"bench:py:txn:{i}", value)
                txn.commit()
                latencies.append((time.perf_counter() - t0) * 1_000_000)
                consecutive_errors = 0
            except Exception as e:
                errors += 1
                consecutive_errors += 1
                if errors <= 3:
                    print(f"[bench] TXN error #{errors}: {e}", file=sys.stderr)

    elif name == "txn_exec":
        for i in range(ops):
            if consecutive_errors >= MAX_CONSECUTIVE_ERRORS:
                break
            t0 = time.perf_counter()
            op = TxnExecOp(op="set", key=f"bench:py:exec:{i}", value=value, ttl_seconds=None)
            try:
                resp = client.exec([op])
                if not resp.ok:
                    raise Exception("TXN_EXEC returned not ok")
                latencies.append((time.perf_counter() - t0) * 1_000_000)
                consecutive_errors = 0
            except Exception as e:
                errors += 1
                consecutive_errors += 1
                if errors <= 3:
                    print(f"[bench] TXN_EXEC error #{errors}: {e}", file=sys.stderr)

    else:
        return {"error": f"Unknown benchmark: {name}"}

    if consecutive_errors >= MAX_CONSECUTIVE_ERRORS:
        print(f"[bench] {name} ABORTED after {MAX_CONSECUTIVE_ERRORS} consecutive errors",
              file=sys.stderr)

    if not latencies:
        return {"ops_per_sec": 0, "avg_us": 0, "p50_us": 0, "p99_us": 0, "p999_us": 0,
                "min_us": 0, "max_us": 0, "total_ops": 0, "errors": errors}

    latencies.sort()
    total_time_s = sum(latencies) / 1_000_000
    return {
        "ops_per_sec": round(len(latencies) / total_time_s) if total_time_s > 0 else 0,
        "avg_us": round(statistics.mean(latencies), 1),
        "p50_us": round(latencies[int(len(latencies) * 0.50)], 1),
        "p99_us": round(latencies[int(len(latencies) * 0.99)], 1),
        "p999_us": round(latencies[int(len(latencies) * 0.999)], 1),
        "min_us": round(latencies[0], 1),
        "max_us": round(latencies[-1], 1),
        "total_ops": len(latencies),
        "errors": errors,
    }


def main():
    # Accept config from file arg or stdin (matching TS driver convention)
    if len(sys.argv) > 1:
        with open(sys.argv[1]) as f:
            config = json.load(f)
    else:
        config = json.loads(sys.stdin.read())
    host = config["host"]
    port = config["port"]
    ops = config.get("operations", 10000)
    value_size = config.get("value_size", 256)
    benchmarks = config.get("benchmarks", ["set", "get", "mixed", "txn_commit"])

    transport_name = config.get("transport", "cleisbin")
    transport = Transport.CLEISBIN if transport_name == "cleisbin" else Transport.GRPC

    client = CleisClient(host=host, port=port, transport=transport)
    client.connect()

    results = {}
    for bench_name in benchmarks:
        results[bench_name] = run_bench(client, bench_name, ops, value_size)

    client.close()

    print(json.dumps({"benchmarks": results}))


if __name__ == "__main__":
    main()
