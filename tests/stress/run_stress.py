#!/usr/bin/env python3
"""Cleis Stress Test Orchestrator

Orchestrates stress tests across all Cleis operating modes using Docker.
Spawns concurrent worker processes that hammer the server through every
possible API permutation while pushing resource limits (RAM, connections, etc).

Modes tested:
  1. standalone           — Single node, default (auto) engine
  2. standalone-inline    — Single node, forced inline engine
  3. standalone-channeled — Single node, forced channeled engine
  4. swarm-async          — 6-node cluster, async replication
  5. swarm-strict         — 6-node cluster, strict per-key locks
  6. swarm-acid           — 6-node cluster, full 2PC

Usage:
    python tests/stress/run_stress.py
    python tests/stress/run_stress.py --modes standalone swarm-async --workers 4 --duration 120
    python tests/stress/run_stress.py --modes standalone --phase oom --duration 300 --workers 16
"""

import argparse
import json
import os
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional

SCRIPT_DIR = Path(__file__).parent.resolve()
REPO_ROOT = SCRIPT_DIR.parent.parent
DOCKER_DIR = REPO_ROOT / "docker"
RESULTS_DIR = SCRIPT_DIR / "results"

# Add the python client to path for cross-node verification
sys.path.insert(0, str(REPO_ROOT / "clients" / "python"))

SETTLE_TIME = 30  # seconds to wait after container start

# Swarm node host ports: node N => base_port + (N-1)*1000
SWARM_NODE_PORTS = [6380, 7380, 8380, 9380, 10380, 11380]

# ═══════════════════════════════════════════════════════════════════════════════
# Mode Definitions
# ═══════════════════════════════════════════════════════════════════════════════

MODES = {
    "standalone": {
        "compose_file": str(DOCKER_DIR / "docker-compose.standalone.yml"),
        "service": "cleis-standalone",
        "host": "127.0.0.1",
        "port": 6380,
        "description": "Single node, auto engine mode",
    },
    "standalone-inline": {
        "compose_file": str(DOCKER_DIR / "docker-compose.stress.yml"),
        "compose_args": ["--profile", "inline"],
        "service": "cleis-inline",
        "host": "127.0.0.1",
        "port": 6480,
        "description": "Single node, forced inline engine",
    },
    "standalone-channeled": {
        "compose_file": str(DOCKER_DIR / "docker-compose.stress.yml"),
        "compose_args": ["--profile", "channeled"],
        "service": "cleis-channeled",
        "host": "127.0.0.1",
        "port": 6580,
        "description": "Single node, forced channeled engine",
    },
    "swarm-async": {
        "compose_file": str(DOCKER_DIR / "docker-compose.swarm.async.yml"),
        "service": "node1",
        "host": "127.0.0.1",
        "port": 6380,
        "is_swarm": True,
        "description": "6-node swarm, async sync (fire-and-forget LWW)",
    },
    "swarm-strict": {
        "compose_file": str(DOCKER_DIR / "docker-compose.swarm.strict.yml"),
        "service": "node1",
        "host": "127.0.0.1",
        "port": 6380,
        "is_swarm": True,
        "description": "6-node swarm, strict sync (per-key distributed lock)",
    },
    "swarm-acid": {
        "compose_file": str(DOCKER_DIR / "docker-compose.swarm.acid.yml"),
        "service": "node1",
        "host": "127.0.0.1",
        "port": 6380,
        "is_swarm": True,
        "description": "6-node swarm, ACID sync (full 2PC)",
    },
}


# ═══════════════════════════════════════════════════════════════════════════════
# Docker Helpers
# ═══════════════════════════════════════════════════════════════════════════════

def docker_compose_cmd(compose_file: str, compose_args: list = None) -> list:
    """Build the base docker compose command."""
    cmd = ["docker", "compose", "-f", compose_file]
    if compose_args:
        cmd.extend(compose_args)
    return cmd


def docker_down(mode_cfg: dict):
    """Tear down containers for a mode."""
    cmd = docker_compose_cmd(mode_cfg["compose_file"], mode_cfg.get("compose_args"))
    cmd.extend(["down", "-v", "--remove-orphans"])
    log(f"  ↓ Tearing down: {' '.join(cmd)}")
    subprocess.run(cmd, cwd=str(REPO_ROOT), capture_output=True, timeout=120)


def docker_up(mode_cfg: dict, build: bool = True):
    """Bring up containers for a mode."""
    cmd = docker_compose_cmd(mode_cfg["compose_file"], mode_cfg.get("compose_args"))
    if build:
        cmd.extend(["up", "--build", "-d"])
    else:
        cmd.extend(["up", "-d"])
    log(f"  ↑ Starting: {' '.join(cmd)}")
    result = subprocess.run(cmd, cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=600)
    if result.returncode != 0:
        log(f"  ✗ Docker up failed:\n{result.stderr}")
        return False
    return True


def docker_logs(mode_cfg: dict) -> str:
    """Capture container logs."""
    cmd = docker_compose_cmd(mode_cfg["compose_file"], mode_cfg.get("compose_args"))
    cmd.extend(["logs", "--tail", "200"])
    result = subprocess.run(cmd, cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=30)
    return result.stdout + result.stderr


def check_container_health(mode_cfg: dict) -> dict:
    """Check container health via docker inspect before teardown.
    
    Returns a dict with:
      - alive: bool (container still running)
      - oom_killed: bool
      - exit_code: int
      - restart_count: int
      - status: str (running, exited, etc.)
      - failures: list of failure reason strings
    """
    service = mode_cfg["service"]
    compose_file = mode_cfg["compose_file"]
    
    # Get the container name from docker compose
    cmd = docker_compose_cmd(compose_file, mode_cfg.get("compose_args"))
    cmd.extend(["ps", "-q", service])
    ps_result = subprocess.run(cmd, cwd=str(REPO_ROOT), capture_output=True, text=True, timeout=10)
    container_id = ps_result.stdout.strip()
    
    if not container_id:
        return {
            "alive": False,
            "oom_killed": False,
            "exit_code": -1,
            "restart_count": -1,
            "status": "not_found",
            "failures": ["Container not found — may have crashed and been removed"],
        }
    
    # Inspect the container
    fmt = '{{.State.Status}}|{{.State.ExitCode}}|{{.State.OOMKilled}}|{{.RestartCount}}'
    inspect_cmd = ["docker", "inspect", container_id, "--format", fmt]
    result = subprocess.run(inspect_cmd, capture_output=True, text=True, timeout=10)
    
    if result.returncode != 0:
        return {
            "alive": False,
            "oom_killed": False,
            "exit_code": -1,
            "restart_count": -1,
            "status": "inspect_failed",
            "failures": [f"docker inspect failed: {result.stderr.strip()}"],
        }
    
    parts = result.stdout.strip().split("|")
    if len(parts) != 4:
        return {
            "alive": False,
            "oom_killed": False,
            "exit_code": -1,
            "restart_count": -1,
            "status": "parse_error",
            "failures": [f"Unexpected inspect output: {result.stdout.strip()}"],
        }
    
    status = parts[0]
    exit_code = int(parts[1]) if parts[1].isdigit() else -1
    oom_killed = parts[2].lower() == "true"
    restart_count = int(parts[3]) if parts[3].isdigit() else 0
    alive = status == "running"
    
    failures = []
    if not alive:
        failures.append(f"Container died (status={status}, exit_code={exit_code})")
    if oom_killed:
        failures.append("Container was OOM-killed by Docker")
    if exit_code not in (0, -1) and not alive:
        if exit_code == 137:
            failures.append("Exit code 137 (SIGKILL — likely OOM)")
        elif exit_code == 139:
            failures.append("Exit code 139 (SIGSEGV — segfault)")
        else:
            failures.append(f"Non-zero exit code: {exit_code}")
    if restart_count > 0:
        failures.append(f"Container restarted {restart_count} time(s) during test")
    
    return {
        "alive": alive,
        "oom_killed": oom_killed,
        "exit_code": exit_code,
        "restart_count": restart_count,
        "status": status,
        "failures": failures,
    }


# ═══════════════════════════════════════════════════════════════════════════════
# Worker Management
# ═══════════════════════════════════════════════════════════════════════════════

def spawn_workers(mode_cfg: dict, num_workers: int, duration: int, phase: str,
                  extra_args: list = None) -> List[dict]:
    """Spawn worker processes and collect their JSON results."""
    worker_script = str(SCRIPT_DIR / "stress_worker.py")
    processes = []
    
    for i in range(num_workers):
        cmd = [
            sys.executable, worker_script,
            "--worker-id", str(i),
            "--host", mode_cfg["host"],
            "--port", str(mode_cfg["port"]),
            "--duration", str(duration),
            "--phase", phase,
        ]
        if extra_args:
            cmd.extend(extra_args)
        
        proc = subprocess.Popen(
            cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=str(REPO_ROOT),
        )
        processes.append(proc)
    
    log(f"  ⚡ Spawned {num_workers} workers (phase={phase}, duration={duration}s)")
    
    # Wait for all workers with a generous timeout
    timeout = duration + 120  # extra buffer for startup/teardown
    results = []
    
    for i, proc in enumerate(processes):
        try:
            stdout, stderr = proc.communicate(timeout=timeout)
            stderr_text = stderr.decode("utf-8", errors="replace")
            if stderr_text.strip():
                # Show worker logs (they go to stderr)
                for line in stderr_text.strip().split("\n"):
                    log(f"    [{i}] {line}")
            
            stdout_text = stdout.decode("utf-8", errors="replace").strip()
            if stdout_text:
                # Find the last JSON line (workers print JSON to stdout)
                for line in reversed(stdout_text.split("\n")):
                    line = line.strip()
                    if line.startswith("{"):
                        try:
                            results.append(json.loads(line))
                            break
                        except json.JSONDecodeError:
                            log(f"    [{i}] ⚠ Bad JSON: {line[:100]}")
                else:
                    log(f"    [{i}] ⚠ No JSON result found")
        except subprocess.TimeoutExpired:
            log(f"    [{i}] ⚠ Worker timed out, killing...")
            proc.kill()
            proc.wait()
    
    return results


def aggregate_results(worker_results: List[dict]) -> dict:
    """Aggregate results from multiple workers into a summary."""
    if not worker_results:
        return {"error": "No worker results"}
    
    total_ops = sum(r.get("total_ops", 0) for r in worker_results)
    total_errors = sum(r.get("total_errors", 0) for r in worker_results)
    total_rejections = sum(r.get("total_rejections", 0) for r in worker_results)
    total_bytes = sum(r.get("bytes_written", 0) for r in worker_results)
    max_elapsed = max(r.get("elapsed_seconds", 0) for r in worker_results)
    
    # Merge ops breakdown
    ops_breakdown = {}
    for r in worker_results:
        for op, count in r.get("ops_breakdown", {}).items():
            ops_breakdown[op] = ops_breakdown.get(op, 0) + count
    
    # Merge error breakdown
    error_breakdown = {}
    for r in worker_results:
        for err, count in r.get("error_breakdown", {}).items():
            error_breakdown[err] = error_breakdown.get(err, 0) + count
    
    # Merge rejection breakdown
    rejection_breakdown = {}
    for r in worker_results:
        for rej, count in r.get("rejection_breakdown", {}).items():
            rejection_breakdown[rej] = rejection_breakdown.get(rej, 0) + count
    
    # Merge expected/unexpected error breakdowns
    expected_error_breakdown = {}
    unexpected_error_breakdown = {}
    total_expected_errors = 0
    total_unexpected_errors = 0
    for r in worker_results:
        for err, count in r.get("expected_error_breakdown", {}).items():
            expected_error_breakdown[err] = expected_error_breakdown.get(err, 0) + count
            total_expected_errors += count
        for err, count in r.get("unexpected_error_breakdown", {}).items():
            unexpected_error_breakdown[err] = unexpected_error_breakdown.get(err, 0) + count
            total_unexpected_errors += count
    
    # Merge latencies (take worst-case p99 across workers)
    latencies = {}
    for r in worker_results:
        for op, lat in r.get("latencies", {}).items():
            if op not in latencies:
                latencies[op] = lat
            else:
                existing = latencies[op]
                existing["count"] = existing.get("count", 0) + lat.get("count", 0)
                existing["p99_us"] = max(existing.get("p99_us", 0), lat.get("p99_us", 0))
                existing["max_us"] = max(existing.get("max_us", 0), lat.get("max_us", 0))
    
    return {
        "num_workers": len(worker_results),
        "elapsed_seconds": round(max_elapsed, 2),
        "total_ops": total_ops,
        "total_errors": total_errors,
        "total_rejections": total_rejections,
        "total_expected_errors": total_expected_errors,
        "total_unexpected_errors": total_unexpected_errors,
        "error_rate_pct": round(total_errors / max(total_ops, 1) * 100, 2),
        "rejection_rate_pct": round(total_rejections / max(total_ops, 1) * 100, 2),
        "aggregate_throughput_ops_sec": round(total_ops / max(max_elapsed, 0.001), 1),
        "bytes_written": total_bytes,
        "bytes_written_mb": round(total_bytes / (1024 * 1024), 2),
        "bytes_written_gb": round(total_bytes / (1024 * 1024 * 1024), 3),
        "ops_breakdown": ops_breakdown,
        "error_breakdown": error_breakdown,
        "rejection_breakdown": rejection_breakdown,
        "expected_error_breakdown": expected_error_breakdown,
        "unexpected_error_breakdown": unexpected_error_breakdown,
        "latencies": latencies,
        "worker_results": worker_results,
    }


# ═══════════════════════════════════════════════════════════════════════════════
# Report Generation
# ═══════════════════════════════════════════════════════════════════════════════

def generate_report(all_results: Dict[str, dict], args) -> str:
    """Generate a comprehensive Markdown stress test report."""
    lines = []
    lines.append("# Cleis Stress Test Report")
    lines.append("")
    lines.append(f"**Generated**: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    lines.append(f"**Workers per mode**: {args.workers}")
    lines.append(f"**Duration per mode**: {args.duration}s")
    lines.append(f"**Phase**: {args.phase}")
    lines.append("")
    
    # Summary table
    lines.append("## Summary")
    lines.append("")
    lines.append("| Mode | Total Ops | Errors | Rejections | Error % | Rejection % | Throughput (ops/s) | Data Written |")
    lines.append("|------|-----------|--------|------------|---------|------------|-------------------|-------------|")
    
    for mode_name, result in all_results.items():
        if "error" in result:
            lines.append(f"| {mode_name} | — | — | — | — | — | — | ⚠ {result['error']} |")
            continue
        lines.append(
            f"| {mode_name} "
            f"| {result['total_ops']:,} "
            f"| {result['total_errors']:,} "
            f"| {result.get('total_rejections', 0):,} "
            f"| {result['error_rate_pct']}% "
            f"| {result.get('rejection_rate_pct', 0)}% "
            f"| {result['aggregate_throughput_ops_sec']:,.1f} "
            f"| {result['bytes_written_gb']:.2f} GB |"
        )
    
    lines.append("")
    
    # Per-mode detail
    for mode_name, result in all_results.items():
        if "error" in result:
            continue
        
        passed = result.get("passed", False)
        verdict = "✅ PASS" if passed else "❌ FAIL"
        
        lines.append(f"---")
        lines.append(f"## {mode_name} — {verdict}")
        lines.append(f"*{MODES.get(mode_name, {}).get('description', '')}*")
        lines.append("")
        
        # Container health
        health = result.get("container_health", {})
        lines.append("### Container Health")
        lines.append("")
        lines.append(f"| Metric | Value |")
        lines.append(f"|--------|-------|")
        lines.append(f"| Status | {health.get('status', 'unknown')} |")
        lines.append(f"| Alive | {'Yes' if health.get('alive') else '**NO**'} |")
        lines.append(f"| OOM Killed | {'**YES**' if health.get('oom_killed') else 'No'} |")
        lines.append(f"| Exit Code | {health.get('exit_code', 'N/A')} |")
        lines.append(f"| Restart Count | {health.get('restart_count', 0)} |")
        lines.append("")
        
        # Failure reasons
        if not passed:
            lines.append("### Failure Reasons")
            lines.append("")
            for reason in result.get("failure_reasons", []):
                lines.append(f"- ❌ {reason}")
            lines.append("")
        
        # Operations breakdown
        lines.append("### Operations Breakdown")
        lines.append("")
        lines.append("| Operation | Count | p99 Latency (µs) | Max Latency (µs) |")
        lines.append("|-----------|-------|------------------|------------------|")
        
        for op in sorted(result.get("ops_breakdown", {}).keys()):
            count = result["ops_breakdown"][op]
            lat = result.get("latencies", {}).get(op, {})
            p99 = f"{lat.get('p99_us', '—'):,}" if 'p99_us' in lat else "—"
            max_l = f"{lat.get('max_us', '—'):,}" if 'max_us' in lat else "—"
            lines.append(f"| {op} | {count:,} | {p99} | {max_l} |")
        
        lines.append("")
        
        # Unexpected errors (the ones that matter for pass/fail)
        if result.get("unexpected_error_breakdown"):
            lines.append("### ❌ Unexpected Errors")
            lines.append("")
            lines.append("> These errors are NOT expected during normal stress testing.")
            lines.append("")
            lines.append("| Error Type | Count |")
            lines.append("|-----------|-------|")
            for err, count in sorted(result["unexpected_error_breakdown"].items(), key=lambda x: -x[1]):
                lines.append(f"| {err} | {count:,} |")
            lines.append("")
        
        # Expected errors (connection noise under pressure)
        if result.get("expected_error_breakdown"):
            lines.append("### Expected Errors (Normal Under Pressure)")
            lines.append("")
            lines.append("| Error Type | Count |")
            lines.append("|-----------|-------|")
            for err, count in sorted(result["expected_error_breakdown"].items(), key=lambda x: -x[1]):
                lines.append(f"| {err} | {count:,} |")
            lines.append("")
        
        # Rejections (server correctly rejected writes due to memory pressure)
        if result.get("rejection_breakdown"):
            lines.append("### OOM Rejections (Healthy Behavior)")
            lines.append("")
            lines.append("> Writes the server **correctly** rejected with `ServerBusy` due to memory pressure.")
            lines.append("")
            lines.append("| Rejection Type | Count |")
            lines.append("|---------------|-------|")
            for rej, count in sorted(result["rejection_breakdown"].items(), key=lambda x: -x[1]):
                lines.append(f"| {rej} | {count:,} |")
            lines.append("")
        
        # Docker logs snippet
        if result.get("docker_logs"):
            lines.append("### Server Logs (tail)")
            lines.append("```")
            lines.append(result["docker_logs"][-2000:])  # last 2000 chars
            lines.append("```")
            lines.append("")
    
    return "\n".join(lines)


# ═══════════════════════════════════════════════════════════════════════════════
# Cross-Node Replication Verification
# ═══════════════════════════════════════════════════════════════════════════════

def seed_replication_keys(mode_cfg: dict) -> dict:
    """Write known test keys to node1 BEFORE stress test runs.

    Called when the server is fresh and healthy, so writes always succeed.
    Returns dict mapping key -> expected_value for later verification.
    """
    from cleis.client import CleisClient

    host = mode_cfg["host"]
    test_keys = {}
    num_test_keys = 10
    sizes = [64, 128, 256, 64, 512, 64, 128, 64, 256, 128]

    try:
        writer = CleisClient(host=host, port=SWARM_NODE_PORTS[0],
                             use_tls=True, verify_cert=False, timeout=10.0)
        for i in range(num_test_keys):
            key = f"repl_verify:{i}"
            val = os.urandom(sizes[i % len(sizes)])
            test_keys[key] = val
            writer.set(key, val)
        writer.close()
        log(f"    ✅ Seeded {num_test_keys} replication test keys on node1")
    except Exception as e:
        log(f"    ❌ Failed to seed replication keys: {e}")
        return {}

    # Wait for async replication to propagate
    time.sleep(3)
    return test_keys


def verify_cross_node_replication(mode_cfg: dict, test_keys: dict) -> dict:
    """GET test keys from every node to verify replication + disk tier survival.

    Only does reads — the test keys were written by seed_replication_keys()
    before the stress test. This verifies data survived OOM kills via
    disk tier persistence and replication to all nodes.
    """
    from cleis.client import CleisClient

    host = mode_cfg["host"]
    num_test_keys = len(test_keys)
    results = {"passed": True, "nodes": {}, "summary": ""}

    if not test_keys:
        results["passed"] = False
        results["summary"] = "No test keys were seeded — cannot verify"
        return results

    # Let containers settle after OOM (they restart with cold data on disk)
    log("    ⏳ Settling 15s for post-stress stabilization...")
    time.sleep(15)

    # Read from every node
    total_hits = 0
    total_misses = 0
    total_errors = 0
    total_checks = num_test_keys * len(SWARM_NODE_PORTS)

    for node_idx, port in enumerate(SWARM_NODE_PORTS):
        node_name = f"node{node_idx + 1}"
        node_result = {"port": port, "hits": 0, "misses": 0,
                       "errors": 0, "mismatches": 0, "details": []}
        try:
            reader = CleisClient(host=host, port=port,
                                 use_tls=True, verify_cert=False, timeout=10.0)
            for key, expected_val in test_keys.items():
                try:
                    resp = reader.get(key)
                    if resp and resp.found and resp.value == expected_val:
                        node_result["hits"] += 1
                        total_hits += 1
                    elif resp and resp.found:
                        node_result["mismatches"] += 1
                        node_result["details"].append(
                            f"{key}: value mismatch (got {len(resp.value)}B, "
                            f"expected {len(expected_val)}B)")
                        total_misses += 1
                    else:
                        node_result["misses"] += 1
                        total_misses += 1
                        node_result["details"].append(f"{key}: NOT FOUND")
                except Exception as e:
                    node_result["errors"] += 1
                    total_errors += 1
                    node_result["details"].append(f"{key}: {type(e).__name__}: {e}")
            reader.close()
        except Exception as e:
            node_result["errors"] = num_test_keys
            total_errors += num_test_keys
            node_result["details"].append(f"Connection failed: {e}")

        results["nodes"][node_name] = node_result

    # Determine overall pass/fail
    hit_pct = (total_hits / total_checks * 100) if total_checks > 0 else 0
    results["total_hits"] = total_hits
    results["total_misses"] = total_misses
    results["total_errors"] = total_errors
    results["total_checks"] = total_checks
    results["hit_pct"] = round(hit_pct, 1)
    results["summary"] = (
        f"{total_hits}/{total_checks} cross-node GETs succeeded ({hit_pct:.1f}%), "
        f"{total_misses} misses, {total_errors} errors"
    )
    # Fail if < 80% hit rate (generous threshold for async under OOM pressure)
    if hit_pct < 80:
        results["passed"] = False

    # 5. Clean up test keys from node1
    try:
        cleaner = CleisClient(host=host, port=SWARM_NODE_PORTS[0],
                              use_tls=True, verify_cert=False, timeout=10.0)
        for key in test_keys:
            try:
                cleaner.delete(key)
            except Exception:
                pass
        cleaner.close()
    except Exception:
        pass

    return results


# ═══════════════════════════════════════════════════════════════════════════════
# Main
# ═══════════════════════════════════════════════════════════════════════════════

def log(msg: str):
    print(msg, flush=True)


def main():
    parser = argparse.ArgumentParser(
        description="Cleis Stress Test Orchestrator — push every mode to its limits",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--modes", nargs="+", default=list(MODES.keys()),
        choices=list(MODES.keys()),
        help="Which modes to test (default: all)",
    )
    parser.add_argument("--workers", type=int, default=8,
                        help="Number of concurrent worker processes (default: 8)")
    parser.add_argument("--duration", type=int, default=60,
                        help="Duration in seconds per mode (default: 60)")
    parser.add_argument("--phase", default="all",
                        choices=["all", "permute", "flood", "oom", "txn_storm",
                                 "batch_bomb", "conn_churn"],
                        help="Which stress phase to run (default: all)")
    parser.add_argument("--no-build", action="store_true",
                        help="Skip docker build (use existing image)")
    parser.add_argument("--skip-down", action="store_true",
                        help="Don't tear down containers after each mode (for debugging)")
    parser.add_argument("--extra-worker-args", nargs="*", default=[],
                        help="Additional args passed to each worker")
    
    args = parser.parse_args()
    
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    
    log("=" * 72)
    log("  CLEIS STRESS TEST")
    log(f"  Modes: {', '.join(args.modes)}")
    log(f"  Workers: {args.workers}")
    log(f"  Duration: {args.duration}s per mode")
    log(f"  Phase: {args.phase}")
    log("=" * 72)
    log("")
    
    all_results = {}
    need_build = not args.no_build
    
    for mode_name in args.modes:
        mode_cfg = MODES[mode_name]
        log(f"{'─' * 72}")
        log(f"▶ Mode: {mode_name} — {mode_cfg['description']}")
        log(f"  Target: {mode_cfg['host']}:{mode_cfg['port']}")
        log(f"{'─' * 72}")
        
        # 1. Tear down any existing containers
        docker_down(mode_cfg)
        
        # 2. Bring up fresh containers
        if not docker_up(mode_cfg, build=need_build):
            log(f"  ✗ Failed to start {mode_name}, skipping...")
            all_results[mode_name] = {"error": "Docker startup failed"}
            continue
        # Only build on first mode
        need_build = False
        
        # 3. Settle
        log(f"  ⏳ Settling for {SETTLE_TIME}s...")
        time.sleep(SETTLE_TIME)
        
        # 3b. Seed replication test keys (swarm modes only, before stress)
        seeded_keys = {}
        if mode_cfg.get("is_swarm"):
            log(f"\n  🔑 Seeding replication test keys (before stress)...")
            seeded_keys = seed_replication_keys(mode_cfg)
        
        # 4. Run stress workers
        worker_results = spawn_workers(
            mode_cfg, args.workers, args.duration, args.phase, args.extra_worker_args
        )
        
        # 4b. Cross-node replication verification (swarm modes only)
        repl_verify = None
        if mode_cfg.get("is_swarm") and seeded_keys:
            log(f"\n  🔍 Cross-node replication verification...")
            repl_verify = verify_cross_node_replication(mode_cfg, seeded_keys)
            result_icon = "✅" if repl_verify["passed"] else "❌"
            log(f"  {result_icon} {repl_verify['summary']}")
            for node_name, nr in repl_verify.get("nodes", {}).items():
                status = "✅" if nr["hits"] == 10 else "⚠" if nr["hits"] > 0 else "❌"
                log(f"    {status} {node_name} (:{nr['port']}): "
                    f"{nr['hits']}/{nr['hits'] + nr['misses'] + nr['errors']} hits"
                    + (f", {nr['misses']} miss" if nr["misses"] else "")
                    + (f", {nr['errors']} err" if nr["errors"] else "")
                    + (f", {nr['mismatches']} mismatch" if nr.get("mismatches") else ""))
                for detail in nr.get("details", []):
                    log(f"      → {detail}")
        
        # 5. Check container health BEFORE teardown
        health = check_container_health(mode_cfg)
        
        # 6. Capture server logs before teardown
        docker_log_text = docker_logs(mode_cfg)
        
        # 7. Aggregate
        result = aggregate_results(worker_results)
        result["docker_logs"] = docker_log_text
        result["container_health"] = health
        if repl_verify:
            result["replication_verify"] = repl_verify
        
        # Determine pass/fail for this mode
        mode_failures = list(health["failures"])  # copy
        if result.get("total_unexpected_errors", 0) > 0:
            mode_failures.append(
                f"{result['total_unexpected_errors']} unexpected client error(s): "
                + ", ".join(f"{k}={v}" for k, v in result.get("unexpected_error_breakdown", {}).items())
            )
        if repl_verify and not repl_verify["passed"]:
            mode_failures.append(f"Replication verify FAILED: {repl_verify['summary']}")
        
        mode_passed = len(mode_failures) == 0
        result["passed"] = mode_passed
        result["failure_reasons"] = mode_failures
        all_results[mode_name] = result
        
        # Console summary
        log(f"\n  ── {mode_name} Summary ──")
        log(f"  Total ops:         {result.get('total_ops', 0):,}")
        log(f"  Throughput:        {result.get('aggregate_throughput_ops_sec', 0):,.1f} ops/sec")
        log(f"  Data written:      {result.get('bytes_written_gb', 0):.2f} GB")
        log(f"  Expected errors:   {result.get('total_expected_errors', 0):,}")
        log(f"  Unexpected errors: {result.get('total_unexpected_errors', 0):,}")
        log(f"  OOM rejections:    {result.get('total_rejections', 0):,}")
        log(f"  Container alive:   {'Yes' if health['alive'] else 'NO — DIED!'}")
        if health.get("restart_count", 0) > 0:
            log(f"  Container restarts: {health['restart_count']}")
        if health.get("oom_killed"):
            log(f"  OOM Killed:        YES — Docker killed the container")
        if repl_verify:
            icon = "✅" if repl_verify["passed"] else "❌"
            log(f"  Replication:       {icon} {repl_verify['summary']}")
        
        if mode_passed:
            log(f"  Verdict:           ✅ PASS")
        else:
            log(f"  Verdict:           ❌ FAIL")
            for reason in mode_failures:
                log(f"    → {reason}")
        log("")
        
        # 8. Tear down
        if not args.skip_down:
            docker_down(mode_cfg)
    
    # Generate report
    log("\n" + "=" * 72)
    log("  GENERATING REPORT")
    log("=" * 72)
    
    report = generate_report(all_results, args)
    report_path = RESULTS_DIR / "stress_report.md"
    report_path.write_text(report, encoding="utf-8")
    log(f"\n  ✓ Report saved to: {report_path}")
    
    # Also save raw JSON
    json_path = RESULTS_DIR / "stress_results.json"
    # Remove docker_logs from JSON output (too large)
    json_results = {}
    for k, v in all_results.items():
        v_copy = {kk: vv for kk, vv in v.items() if kk != "docker_logs"}
        json_results[k] = v_copy
    json_path.write_text(json.dumps(json_results, indent=2), encoding="utf-8")
    log(f"  ✓ Raw JSON saved to: {json_path}")
    
    # Final summary with PASS/FAIL verdict
    log(f"\n{'=' * 72}")
    log("  FINAL VERDICT")
    log(f"{'=' * 72}")
    
    total_all_ops = sum(r.get("total_ops", 0) for r in all_results.values())
    total_all_gb = sum(r.get("bytes_written_gb", 0) for r in all_results.values())
    
    log(f"  Total operations:  {total_all_ops:,}")
    log(f"  Total data:        {total_all_gb:.2f} GB")
    log("")
    
    any_failed = False
    for mode_name, result in all_results.items():
        if "error" in result and "passed" not in result:
            log(f"  {mode_name}: ⚠ SKIPPED ({result['error']})")
            any_failed = True
        elif result.get("passed", False):
            log(f"  {mode_name}: ✅ PASS")
        else:
            log(f"  {mode_name}: ❌ FAIL")
            for reason in result.get("failure_reasons", []):
                log(f"    → {reason}")
            any_failed = True
    
    log("")
    if any_failed:
        log("  ══════════════════════════════════════")
        log("  ❌ OVERALL: FAIL")
        log("  ══════════════════════════════════════")
        sys.exit(1)
    else:
        log("  ══════════════════════════════════════")
        log("  ✅ OVERALL: PASS")
        log("  ══════════════════════════════════════")


if __name__ == "__main__":
    main()
