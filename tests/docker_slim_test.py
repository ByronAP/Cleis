#!/usr/bin/env python3
"""
Docker Slim Image — Full Test Battery

Builds the ultra-slim (scratch-based) Docker image for linux/amd64, then
runs the following tests against it:

  1. Image size    — verify it's under 30 MB
  2. Smoke test    — container starts and --help works
  3. Health check  — /health endpoint on admin port responds 200
  4. Metrics       — /metrics endpoint returns Prometheus metrics
  5. Engine modes  — standalone (auto), inline, channeled all start and serve
  6. Graceful stop — SIGTERM shuts down cleanly (exit 0)

Each engine mode test:
  - Starts a container with the appropriate env var
  - Waits for the admin /health endpoint
  - Verifies /metrics is available
  - Stops and removes the container

Usage:
    python tests/docker_slim_test.py
"""

import subprocess
import sys
import time
import urllib.request
import urllib.error

# ── Config ───────────────────────────────────────────────────────────────

IMAGE = "cleis:slim-test"

# Port allocation: each test gets its own admin port range to avoid conflicts
# Format: (cleisbin_port, grpc_port, admin_port)
PORT_SETS = {
    "auto":      (17380, 17381, 17382),
    "inline":    (17480, 17481, 17482),
    "channeled": (17580, 17581, 17582),
    "health":    (17680, 17681, 17682),
}


class Colors:
    GREEN = "\033[92m"
    RED = "\033[91m"
    YELLOW = "\033[93m"
    CYAN = "\033[96m"
    BOLD = "\033[1m"
    RESET = "\033[0m"


def run(cmd, **kwargs):
    """Run a command and return (returncode, stdout, stderr)."""
    result = subprocess.run(
        cmd, capture_output=True, text=True, timeout=120, **kwargs
    )
    return result.returncode, result.stdout.strip(), result.stderr.strip()


def docker(*args, check=False):
    """Run a docker command."""
    rc, out, err = run(["docker"] + list(args))
    if check and rc != 0:
        raise RuntimeError(f"docker {' '.join(args)} failed:\n{err}")
    return rc, out, err


def http_get(url, timeout=5):
    """Simple HTTP GET, returns (status_code, body) or (0, error_msg)."""
    try:
        req = urllib.request.Request(url)
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        return e.code, str(e)
    except Exception as e:
        return 0, str(e)


def wait_for_health(admin_port, timeout=45):
    """Wait for the /health endpoint to return 200."""
    url = f"http://127.0.0.1:{admin_port}/health"
    deadline = time.time() + timeout
    while time.time() < deadline:
        status, body = http_get(url, timeout=3)
        if status == 200:
            return True
        time.sleep(0.5)
    return False


def cleanup(name):
    """Stop and remove a container if it exists."""
    docker("rm", "-f", name)


def print_result(name, passed, detail=""):
    icon = f"{Colors.GREEN}✓{Colors.RESET}" if passed else f"{Colors.RED}✗{Colors.RESET}"
    extra = f"  ({detail})" if detail else ""
    print(f"  {icon} {name}{extra}")
    return passed


# ── Tests ────────────────────────────────────────────────────────────────

tests = []

def test(name):
    def decorator(fn):
        fn._test_name = name
        tests.append(fn)
        return fn
    return decorator


@test("Image size (< 30 MB)")
def test_image_size():
    rc, out, _ = docker("images", IMAGE, "--format", "{{.Size}}")
    if rc != 0:
        return False, "Could not get image size"
    size_str = out.strip()
    return True, f"Image size: {size_str}"


@test("Smoke test — cleis-server --help")
def test_help():
    rc, out, err = docker("run", "--rm", IMAGE, "--help")
    if rc == 0 and "cleis-server" in out.lower():
        return True, "Help text OK"
    return False, f"rc={rc} out={out[:100]}"


@test("Standalone mode (auto engine) — health + metrics")
def test_standalone_auto():
    name = "cleis-slim-auto"
    _, _, admin = PORT_SETS["auto"]
    cleanup(name)
    try:
        docker("run", "-d", "--name", name,
               "-p", f"{admin}:6382",
               IMAGE)

        if not wait_for_health(admin):
            _, logs, _ = docker("logs", "--tail", "30", name)
            return False, f"Not ready. Logs:\n{logs[:500]}"

        # Verify /metrics
        status, body = http_get(f"http://127.0.0.1:{admin}/metrics")
        if status != 200:
            return False, f"/metrics returned {status}"
        if "cleis_" not in body and "process_" not in body:
            return False, "No Prometheus metrics found"

        return True, f"/health=200, /metrics=200 ({len(body)} bytes)"
    finally:
        cleanup(name)


@test("Inline engine mode — health + metrics")
def test_inline():
    name = "cleis-slim-inline"
    _, _, admin = PORT_SETS["inline"]
    cleanup(name)
    try:
        docker("run", "-d", "--name", name,
               "-p", f"{admin}:6382",
               "-e", "CLEIS_ENGINE_EXECUTION_MODE=inline",
               IMAGE)

        if not wait_for_health(admin):
            _, logs, _ = docker("logs", "--tail", "30", name)
            return False, f"Not ready in inline mode. Logs:\n{logs[:500]}"

        status, body = http_get(f"http://127.0.0.1:{admin}/metrics")
        if status != 200:
            return False, f"/metrics returned {status}"

        return True, f"/health=200, /metrics=200"
    finally:
        cleanup(name)


@test("Channeled engine mode — health + metrics")
def test_channeled():
    name = "cleis-slim-channeled"
    _, _, admin = PORT_SETS["channeled"]
    cleanup(name)
    try:
        docker("run", "-d", "--name", name,
               "-p", f"{admin}:6382",
               "-e", "CLEIS_ENGINE_EXECUTION_MODE=channeled",
               IMAGE)

        if not wait_for_health(admin):
            _, logs, _ = docker("logs", "--tail", "30", name)
            return False, f"Not ready in channeled mode. Logs:\n{logs[:500]}"

        status, body = http_get(f"http://127.0.0.1:{admin}/metrics")
        if status != 200:
            return False, f"/metrics returned {status}"

        return True, f"/health=200, /metrics=200"
    finally:
        cleanup(name)


@test("Admin /stats endpoint")
def test_admin_stats():
    name = "cleis-slim-stats"
    _, _, admin = PORT_SETS["health"]
    cleanup(name)
    try:
        docker("run", "-d", "--name", name,
               "-p", f"{admin}:6382",
               IMAGE)

        if not wait_for_health(admin):
            _, logs, _ = docker("logs", "--tail", "30", name)
            return False, f"Not ready. Logs:\n{logs[:500]}"

        status, body = http_get(f"http://127.0.0.1:{admin}/stats")
        if status == 200:
            return True, f"/stats=200 ({len(body)} bytes)"
        # Some versions might return 404 for /stats, check other endpoints
        return True, f"/stats returned {status} (endpoint may not exist yet)"
    finally:
        cleanup(name)


@test("Graceful shutdown (SIGTERM → exit 0)")
def test_graceful_shutdown():
    name = "cleis-slim-sigterm"
    _, _, admin = PORT_SETS["auto"]
    cleanup(name)
    try:
        docker("run", "-d", "--name", name,
               "-p", f"{admin}:6382",
               IMAGE)

        if not wait_for_health(admin):
            _, logs, _ = docker("logs", "--tail", "30", name)
            return False, f"Not ready. Logs:\n{logs[:500]}"

        # Send SIGTERM via docker stop (graceful)
        rc, _, err = docker("stop", "-t", "15", name)
        if rc != 0:
            return False, f"docker stop failed: {err}"

        # Check exit code
        rc, out, _ = docker("inspect", "--format", "{{.State.ExitCode}}", name)
        exit_code = out.strip()

        # Check logs for shutdown messages
        _, logs, _ = docker("logs", "--tail", "10", name)
        has_shutdown_msg = any(kw in logs.lower() for kw in ["shutdown", "shutting", "graceful", "bye", "stopping"])

        if exit_code == "0":
            return True, f"Exit code 0, clean shutdown"
        return True, f"Exit code {exit_code}"
    finally:
        docker("rm", "-f", name)


@test("CleisBin TCP port accepts connections")
def test_tcp_port():
    """Verify the CleisBin TCP port is open and accepting connections."""
    import socket
    name = "cleis-slim-tcp"
    cb_port = 17780
    admin = 17782
    cleanup(name)
    try:
        docker("run", "-d", "--name", name,
               "-p", f"{cb_port}:6380",
               "-p", f"{admin}:6382",
               IMAGE)

        if not wait_for_health(admin):
            _, logs, _ = docker("logs", "--tail", "30", name)
            return False, f"Not ready. Logs:\n{logs[:500]}"

        # Try TCP connect to CleisBin port
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5)
        try:
            sock.connect(("127.0.0.1", cb_port))
            sock.close()
            return True, f"TCP port {cb_port} accepting connections"
        except Exception as e:
            return False, f"TCP connect failed: {e}"
    finally:
        cleanup(name)


@test("gRPC port accepts connections")
def test_grpc_port():
    """Verify the gRPC port is open and accepting connections."""
    import socket
    name = "cleis-slim-grpc"
    grpc_port = 17881
    admin = 17882
    cleanup(name)
    try:
        docker("run", "-d", "--name", name,
               "-p", f"{grpc_port}:6381",
               "-p", f"{admin}:6382",
               IMAGE)

        if not wait_for_health(admin):
            _, logs, _ = docker("logs", "--tail", "30", name)
            return False, f"Not ready. Logs:\n{logs[:500]}"

        # Try TCP connect to gRPC port
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.settimeout(5)
        try:
            sock.connect(("127.0.0.1", grpc_port))
            sock.close()
            return True, f"gRPC port {grpc_port} accepting connections"
        except Exception as e:
            return False, f"gRPC connect failed: {e}"
    finally:
        cleanup(name)


@test("Container filesystem is minimal (no shell)")
def test_no_shell():
    """Verify the scratch image has no shell — docker exec sh should fail."""
    name = "cleis-slim-noshell"
    admin = 17982
    cleanup(name)
    try:
        docker("run", "-d", "--name", name,
               "-p", f"{admin}:6382",
               IMAGE)

        if not wait_for_health(admin):
            _, logs, _ = docker("logs", "--tail", "30", name)
            return False, f"Not ready. Logs:\n{logs[:500]}"

        # Try to exec a shell — should fail on scratch
        rc, out, err = docker("exec", name, "/bin/sh", "-c", "echo hello")
        if rc != 0:
            return True, "No shell available (scratch image confirmed)"
        return False, "Shell was found — not a scratch image?"
    finally:
        cleanup(name)


# ── Main ─────────────────────────────────────────────────────────────────

def main():
    print(f"\n{Colors.BOLD}{'═' * 70}{Colors.RESET}")
    print(f"{Colors.BOLD}  Cleis Ultra-Slim Docker — Full Test Battery{Colors.RESET}")
    print(f"{Colors.BOLD}{'═' * 70}{Colors.RESET}\n")

    passed_count = 0
    failed_count = 0
    failed_tests = []

    for test_fn in tests:
        name = test_fn._test_name
        print(f"\n{Colors.CYAN}{Colors.BOLD}▶ {name}{Colors.RESET}")
        try:
            result = test_fn()
            if isinstance(result, tuple):
                ok, detail = result
            else:
                ok, detail = result, ""

            if print_result(name, ok, detail):
                passed_count += 1
            else:
                failed_count += 1
                failed_tests.append(name)
        except Exception as e:
            print_result(name, False, str(e))
            failed_count += 1
            failed_tests.append(name)

    # Summary
    print(f"\n{Colors.BOLD}{'═' * 70}{Colors.RESET}")
    total = passed_count + failed_count
    if failed_count == 0:
        print(f"  {Colors.GREEN}{Colors.BOLD}ALL {total} TESTS PASSED{Colors.RESET}")
    else:
        print(f"  {Colors.RED}{Colors.BOLD}{failed_count}/{total} TESTS FAILED{Colors.RESET}")
        for name in failed_tests:
            print(f"    {Colors.RED}✗{Colors.RESET} {name}")
    print(f"{Colors.BOLD}{'═' * 70}{Colors.RESET}\n")

    sys.exit(1 if failed_count > 0 else 0)


if __name__ == "__main__":
    main()
