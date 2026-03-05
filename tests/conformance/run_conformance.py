#!/usr/bin/env python3
"""
Cleis Conformance Test Runner

A universal test runner that parses TOML spec files and drives each client SDK
through every test case against a real Cleis server.

Usage:
    python run_conformance.py --host 127.0.0.1 --port 6380 --client python
    python run_conformance.py --host 127.0.0.1 --port 6380 --client all

Clients are driven through their native CleisBin transport by default,
with optional --transport flag to test gRPC/QUIC.
"""

import argparse
import base64
import json
import os
import subprocess
import sys
import time
from pathlib import Path

try:
    import tomllib
except ImportError:
    import tomli as tomllib  # Python 3.10 fallback


SPEC_DIR = Path(__file__).parent / "specs"
RESULTS_DIR = Path(__file__).parent / "results"


class Colors:
    GREEN = "\033[92m"
    RED = "\033[91m"
    YELLOW = "\033[93m"
    CYAN = "\033[96m"
    BOLD = "\033[1m"
    RESET = "\033[0m"


def load_specs() -> list:
    """Load and parse all TOML spec files."""
    specs = []
    for toml_file in sorted(SPEC_DIR.glob("*.toml")):
        with open(toml_file, "rb") as f:
            data = tomllib.load(f)
        for test in data.get("test", []):
            test["_source"] = toml_file.stem
            specs.append(test)
    return specs


def run_test_via_harness(
    harness_cmd: list[str],
    test: dict,
    host: str,
    port: int,
    transport: str,
) -> dict:
    """Run a single test by sending it to a client harness process via stdin."""
    test_payload = {
        "host": host,
        "port": port,
        "transport": transport,
        "test": test,
    }

    try:
        result = subprocess.run(
            harness_cmd,
            input=json.dumps(test_payload),
            capture_output=True,
            text=True,
            timeout=30,
        )
        if result.returncode != 0:
            return {
                "passed": False,
                "error": f"Harness exit code {result.returncode}: {result.stderr.strip()}",
            }
        try:
            return json.loads(result.stdout.strip())
        except json.JSONDecodeError:
            return {
                "passed": False,
                "error": f"Invalid JSON from harness: {result.stdout[:200]}",
            }
    except subprocess.TimeoutExpired:
        return {"passed": False, "error": "Timeout (30s)"}
    except FileNotFoundError:
        return {"passed": False, "error": f"Harness not found: {harness_cmd[0]}"}


HARNESS_COMMANDS = {
    "python": [sys.executable, str(Path(__file__).parent / "harnesses" / "python_harness.py")],
    "typescript": ["node", str(Path(__file__).parent / "harnesses" / "ts_harness.js")],
    "rust": [str(Path(__file__).parent / "harnesses" / "rust_harness")],
    "go": [str(Path(__file__).parent / "harnesses" / "go_harness")],
    "java": ["java", "-jar", str(Path(__file__).parent / "harnesses" / "java_harness.jar")],
    "dotnet": ["dotnet", "run", "--project", str(Path(__file__).parent / "harnesses" / "dotnet_harness")],
}


def run_suite(
    client: str,
    host: str,
    port: int,
    transport: str,
    specs: list[dict],
) -> dict:
    """Run all tests for a client and return results."""
    harness_cmd = HARNESS_COMMANDS.get(client)
    if not harness_cmd:
        print(f"{Colors.RED}Unknown client: {client}{Colors.RESET}")
        return {"client": client, "passed": 0, "failed": 0, "skipped": 0, "tests": []}

    passed = failed = skipped = 0
    results = []

    for test in specs:
        test_transport = test.get("transport", "all")
        if test_transport != "all" and test_transport != transport:
            skipped += 1
            results.append({"name": test["name"], "status": "SKIP", "reason": f"transport={test_transport}"})
            continue

        result = run_test_via_harness(harness_cmd, test, host, port, transport)
        if result.get("passed"):
            passed += 1
            status = "PASS"
            icon = f"{Colors.GREEN}✓{Colors.RESET}"
        else:
            failed += 1
            status = "FAIL"
            icon = f"{Colors.RED}✗{Colors.RESET}"

        results.append({
            "name": test["name"],
            "status": status,
            "error": result.get("error"),
            "duration_ms": result.get("duration_ms"),
        })

        error_msg = f"  ({result.get('error', '')})" if result.get("error") else ""
        duration = f"  {result.get('duration_ms', 0):.1f}ms" if result.get("duration_ms") else ""
        print(f"  {icon} {test['_source']}/{test['name']}{duration}{error_msg}")

    return {
        "client": client,
        "transport": transport,
        "passed": passed,
        "failed": failed,
        "skipped": skipped,
        "tests": results,
    }


def print_summary(all_results: list[dict]):
    """Print a formatted summary table."""
    print(f"\n{Colors.BOLD}{'═' * 70}{Colors.RESET}")
    print(f"{Colors.BOLD}  CONFORMANCE RESULTS{Colors.RESET}")
    print(f"{Colors.BOLD}{'═' * 70}{Colors.RESET}")
    print(f"  {'Client':<15} {'Transport':<12} {'Passed':>8} {'Failed':>8} {'Skipped':>8} {'Result':>10}")
    print(f"  {'─' * 65}")

    for r in all_results:
        result_str = f"{Colors.GREEN}PASS{Colors.RESET}" if r["failed"] == 0 else f"{Colors.RED}FAIL{Colors.RESET}"
        print(f"  {r['client']:<15} {r['transport']:<12} {r['passed']:>8} {r['failed']:>8} {r['skipped']:>8} {result_str:>10}")

    print(f"  {'─' * 65}")
    total_passed = sum(r["passed"] for r in all_results)
    total_failed = sum(r["failed"] for r in all_results)
    total_skipped = sum(r["skipped"] for r in all_results)
    overall = f"{Colors.GREEN}ALL PASS{Colors.RESET}" if total_failed == 0 else f"{Colors.RED}FAILURES{Colors.RESET}"
    print(f"  {'TOTAL':<15} {'':12} {total_passed:>8} {total_failed:>8} {total_skipped:>8} {overall}")
    print()


def main():
    parser = argparse.ArgumentParser(description="Cleis Conformance Test Runner")
    parser.add_argument("--host", default="127.0.0.1", help="Cleis server host")
    parser.add_argument("--port", type=int, default=6380, help="Cleis server port")
    parser.add_argument("--client", default="all", help="Client to test (python|typescript|rust|go|java|dotnet|all)")
    parser.add_argument("--transport", default="cleisbin", help="Transport to test (cleisbin|grpc|all)")
    args = parser.parse_args()

    specs = load_specs()
    print(f"{Colors.BOLD}Cleis Conformance Suite{Colors.RESET}")
    print(f"  Loaded {len(specs)} tests from {len(list(SPEC_DIR.glob('*.toml')))} spec files")
    print(f"  Server: {args.host}:{args.port}")
    print()

    clients = list(HARNESS_COMMANDS.keys()) if args.client == "all" else [args.client]
    transports = ["cleisbin", "grpc"] if args.transport == "all" else [args.transport]

    all_results = []
    for client in clients:
        for transport in transports:
            print(f"{Colors.CYAN}{Colors.BOLD}▶ {client} ({transport}){Colors.RESET}")
            result = run_suite(client, args.host, args.port, transport, specs)
            all_results.append(result)
            print()

    print_summary(all_results)

    # Save results as JSON
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    ts = time.strftime("%Y%m%d_%H%M%S")
    results_file = RESULTS_DIR / f"conformance_{ts}.json"
    with open(results_file, "w") as f:
        json.dump(all_results, f, indent=2)
    print(f"  Results saved to {results_file}")

    sys.exit(1 if any(r["failed"] > 0 for r in all_results) else 0)


if __name__ == "__main__":
    main()
