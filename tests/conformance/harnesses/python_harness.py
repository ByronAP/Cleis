#!/usr/bin/env python3
"""
Python conformance test harness for Cleis.

Reads a test definition from stdin (JSON), executes it against a Cleis server
using the Python client, and writes JSON results to stdout.
"""

import base64
import json
import sys
import time

# Add parent directories to path
sys.path.insert(0, str(__import__("pathlib").Path(__file__).resolve().parents[3] / "clients" / "python"))

from cleis.client import CleisClient, Transport
from cleis.errors import ServerError


def execute_test(test_def: dict) -> dict:
    """Execute a single conformance test and return results."""
    host = test_def["host"]
    port = test_def["port"]
    transport_name = test_def["transport"]
    test = test_def["test"]

    transport = Transport.CLEISBIN if transport_name == "cleisbin" else Transport.GRPC

    start = time.perf_counter()
    client = CleisClient(host=host, port=port, transport=transport)
    client.connect()

    txn = None
    captured = {}
    step_results = []

    try:
        for i, step in enumerate(test.get("steps", [])):
            action = step["action"]
            step_result = {"step": i, "action": action}

            try:
                if action == "SLEEP":
                    time.sleep(step.get("duration_ms", 0) / 1000.0)
                    step_result["passed"] = True

                elif action == "PING":
                    result = client.ping()
                    code = "Ok"
                    step_result["passed"] = check_expect(step, code, {"pong": result})

                elif action == "SET":
                    value = get_value(step)
                    try:
                        client.set(
                            step["key"], value,
                            ttl_seconds=step.get("ttl_seconds", 0),
                            if_not_exists=step.get("if_not_exists", False),
                        )
                        code = "Ok"
                    except ServerError as e:
                        code = error_code_name(e.code)
                    step_result["passed"] = check_expect(step, code)

                elif action == "GET":
                    result = client.get(step["key"])
                    if result.found:
                        code = "Ok"
                        step_result["passed"] = check_expect(step, code, None, result.value)
                    else:
                        code = "NotFound"
                        step_result["passed"] = check_expect(step, code)

                elif action == "DELETE":
                    deleted = client.delete(step["key"])
                    code = "Ok"
                    step_result["passed"] = check_expect(step, code, {"deleted": deleted})

                elif action == "EXISTS":
                    exists = client.exists(step["key"])
                    code = "Ok"
                    step_result["passed"] = check_expect(step, code, {"exists": exists})

                elif action == "MGET":
                    results = client.mget(step["keys"])
                    code = "Ok"
                    step_result["passed"] = check_expect(step, code)

                elif action == "MSET":
                    entries = {e["key"]: e["value"].encode() for e in step.get("entries", [])}
                    client.mset(entries)
                    code = "Ok"
                    step_result["passed"] = check_expect(step, code)

                elif action == "TXN_BEGIN":
                    timeout_ms = step.get("timeout_ms", 30000)
                    txn = client.begin(timeout_ms=timeout_ms)
                    captured["txn_id"] = txn.txn_id
                    code = "Ok"
                    step_result["passed"] = check_expect(step, code)

                elif action == "TXN_GET":
                    if txn is None:
                        step_result["passed"] = False
                        step_result["error"] = "No active transaction"
                    else:
                        result = txn.get(step["key"])
                        if result.found:
                            code = "Ok"
                            step_result["passed"] = check_expect(step, code, None, result.value)
                        else:
                            code = "NotFound"
                            step_result["passed"] = check_expect(step, code)

                elif action == "TXN_SET":
                    if txn is None:
                        step_result["passed"] = False
                    else:
                        value = get_value(step)
                        txn.set(step["key"], value)
                        code = "Ok"
                        step_result["passed"] = check_expect(step, code)

                elif action == "TXN_DELETE":
                    if txn is None:
                        step_result["passed"] = False
                    else:
                        txn.delete(step["key"])
                        code = "Ok"
                        step_result["passed"] = check_expect(step, code)

                elif action == "TXN_COMMIT":
                    if txn is None:
                        step_result["passed"] = False
                    else:
                        try:
                            txn.commit()
                            code = "Ok"
                        except ServerError as e:
                            code = error_code_name(e.code)
                        txn = None
                        step_result["passed"] = check_expect(step, code)

                elif action == "TXN_ABORT":
                    if txn is None:
                        step_result["passed"] = False
                    else:
                        txn.abort()
                        txn = None
                        code = "Ok"
                        step_result["passed"] = check_expect(step, code)

                elif action == "QUERY":
                    result = client.query(step["cql"])
                    code = "Ok"
                    step_result["passed"] = check_expect(step, code)

                else:
                    step_result["passed"] = False
                    step_result["error"] = f"Unknown action: {action}"

            except ServerError as e:
                code = error_code_name(e.code)
                step_result["passed"] = check_expect(step, code)
            except Exception as e:
                step_result["passed"] = False
                step_result["error"] = str(e)

            step_results.append(step_result)

            if not step_result["passed"]:
                elapsed = (time.perf_counter() - start) * 1000
                return {
                    "passed": False,
                    "duration_ms": elapsed,
                    "error": step_result.get("error", f"Step {i} ({action}) failed: expected {step.get('expect_code', '?')}"),
                    "steps": step_results,
                }

    finally:
        try:
            client.close()
        except Exception:
            pass

    elapsed = (time.perf_counter() - start) * 1000
    return {"passed": True, "duration_ms": elapsed, "steps": step_results}


def get_value(step: dict) -> bytes:
    if "value_base64" in step:
        return base64.b64decode(step["value_base64"])
    return step.get("value", "").encode("utf-8")


def check_expect(step: dict, actual_code: str, fields: dict = None, value: bytes = None) -> bool:
    expected = step.get("expect_code")
    if expected and expected != actual_code:
        return False

    if "expect_value" in step and value is not None:
        if value.decode("utf-8", errors="replace") != step["expect_value"]:
            return False

    if "expect_value_base64" in step and value is not None:
        if base64.b64encode(value).decode() != step["expect_value_base64"]:
            return False

    if "expect_field" in step and fields is not None:
        for k, v in step["expect_field"].items():
            if fields.get(k) != v:
                return False

    return True


CODE_NAMES = {
    0x0000: "Ok", 0x0001: "NotFound", 0x0002: "TxnConflict",
    0x0003: "Expired", 0x0004: "AlreadyExists", 0x0010: "AuthRequired",
    0x0011: "AuthFailed", 0x0012: "PermissionDenied",
    0x0020: "BadRequest", 0x0021: "SyntaxError",
    0x00FE: "ServerBusy", 0x00FF: "InternalError",
}


def error_code_name(code: int) -> str:
    return CODE_NAMES.get(code, f"Unknown(0x{code:04X})")


if __name__ == "__main__":
    test_def = json.loads(sys.stdin.read())
    result = execute_test(test_def)
    print(json.dumps(result))
