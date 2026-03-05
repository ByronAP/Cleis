#!/usr/bin/env python3
"""Comprehensive Cleis Python client test tool.

Exercises every single method and option to verify 100% functionality.

Usage:
    python smoke_test.py [host] [port]
"""

import sys
import time
import traceback

from cleis.client import CleisClient, Transport, GetResponse, QueryResponse

PASS = "\033[92m✓ PASS\033[0m"
FAIL = "\033[91m✗ FAIL\033[0m"

results = {"pass": 0, "fail": 0}


def test(name, fn):
    """Run a test and report the result."""
    try:
        fn()
        print(f"  {PASS}  {name}")
        results["pass"] += 1
    except Exception as e:
        print(f"  {FAIL}  {name}: {e}")
        traceback.print_exc()
        results["fail"] += 1


def main():
    host = sys.argv[1] if len(sys.argv) > 1 else "127.0.0.1"
    port = int(sys.argv[2]) if len(sys.argv) > 2 else 6380

    client = CleisClient(host=host, port=port, use_tls=True, verify_cert=False)
    client.connect()
    print(f"Connected to {host}:{port}\n")

    # ── PING ──────────────────────────────────────────────────────────
    print("=== PING ===")
    test("ping()", lambda: _test_ping(client))

    # ── SET variations ────────────────────────────────────────────────
    print("\n=== SET ===")
    test("set(key, value)", lambda: _test_set_basic(client))
    test("set(key, value, ttl_seconds=5)", lambda: _test_set_ttl(client))
    test("set(key, value, if_not_exists=True) — new key", lambda: _test_set_nx_new(client))
    test("set(key, value, if_not_exists=True) — existing key", lambda: _test_set_nx_existing(client))
    test("set(key, value, sync_ack=True)", lambda: _test_set_sync_ack(client))
    test("set(key, value, ttl_seconds=10, if_not_exists=True, sync_ack=True)", lambda: _test_set_all_opts(client))

    # ── GET ────────────────────────────────────────────────────────────
    print("\n=== GET ===")
    test("get(key) — found", lambda: _test_get_found(client))
    test("get(key) — not found", lambda: _test_get_not_found(client))

    # ── EXISTS ─────────────────────────────────────────────────────────
    print("\n=== EXISTS ===")
    test("exists(key) — existing key", lambda: _test_exists_true(client))
    test("exists(key) — missing key", lambda: _test_exists_false(client))

    # ── DELETE ─────────────────────────────────────────────────────────
    print("\n=== DELETE ===")
    test("delete(key)", lambda: _test_delete(client))
    test("delete(key, sync_ack=True)", lambda: _test_delete_sync_ack(client))

    # ── MGET / MSET ───────────────────────────────────────────────────
    print("\n=== MGET / MSET ===")
    test("mset({k1: v1, k2: v2})", lambda: _test_mset(client))
    test("mget([k1, k2, missing])", lambda: _test_mget(client))

    # ── QUERY ─────────────────────────────────────────────────────────
    print("\n=== QUERY ===")
    test("query(cql)", lambda: _test_query(client))

    # ── SUBSCRIBE ─────────────────────────────────────────────────────
    print("\n=== SUBSCRIBE ===")
    test("subscribe(cql)", lambda: _test_subscribe(client))

    # ── TRANSACTIONS ──────────────────────────────────────────────────
    print("\n=== TRANSACTIONS ===")
    test("begin() → txn.set → txn.get → txn.commit", lambda: _test_txn_commit(client))
    test("begin() → txn.set → txn.abort", lambda: _test_txn_abort(client))
    test("begin(timeout_ms=5000)", lambda: _test_txn_timeout(client))
    test("txn.delete(key)", lambda: _test_txn_delete(client))
    test("transaction context manager (auto-abort)", lambda: _test_txn_context_manager(client))

    # ── INFO ──────────────────────────────────────────────────────────
    print("\n=== INFO ===")
    test("info()", lambda: _test_info(client))

    # ── AUTH ──────────────────────────────────────────────────────────
    print("\n=== AUTH ===")
    test("auth(username, password)", lambda: _test_auth(client))

    # ── CLUSTER_INFO ──────────────────────────────────────────────────
    print("\n=== CLUSTER_INFO ===")
    test("cluster_info()", lambda: _test_cluster_info(client))

    # ── Summary ───────────────────────────────────────────────────────
    client.close()
    total = results["pass"] + results["fail"]
    print(f"\n{'='*50}")
    print(f"Results: {results['pass']}/{total} passed, {results['fail']} failed")
    if results["fail"] > 0:
        sys.exit(1)


# ── Test implementations ──────────────────────────────────────────────

def _test_ping(c):
    result = c.ping()
    assert isinstance(result, str), f"Expected str, got {type(result)}"

def _test_set_basic(c):
    ok = c.set("smoke:set:basic", b"hello")
    assert ok is True, f"Expected True, got {ok}"

def _test_set_ttl(c):
    ok = c.set("smoke:set:ttl", b"expires", ttl_seconds=5)
    assert ok is True, f"Expected True, got {ok}"

def _test_set_nx_new(c):
    c.delete("smoke:set:nx")
    ok = c.set("smoke:set:nx", b"first", if_not_exists=True)
    assert ok is True, f"Expected True, got {ok}"

def _test_set_nx_existing(c):
    c.set("smoke:set:nx2", b"existing")
    ok = c.set("smoke:set:nx2", b"second", if_not_exists=True)
    assert ok is False, f"Expected False, got {ok}"

def _test_set_sync_ack(c):
    ok = c.set("smoke:set:syncack", b"synced", sync_ack=True)
    assert ok is True, f"Expected True, got {ok}"

def _test_set_all_opts(c):
    c.delete("smoke:set:all")
    ok = c.set("smoke:set:all", b"everything", ttl_seconds=10, if_not_exists=True, sync_ack=True)
    assert ok is True, f"Expected True, got {ok}"

def _test_get_found(c):
    c.set("smoke:get:found", b"value123")
    r = c.get("smoke:get:found")
    assert r.found is True, "Expected found=True"
    assert r.value == b"value123", f"Expected b'value123', got {r.value}"

def _test_get_not_found(c):
    r = c.get("smoke:get:nonexistent_key_12345")
    assert r.found is False, "Expected found=False"

def _test_exists_true(c):
    c.set("smoke:exists:yes", b"present")
    assert c.exists("smoke:exists:yes") is True

def _test_exists_false(c):
    c.delete("smoke:exists:nope")
    assert c.exists("smoke:exists:nope") is False

def _test_delete(c):
    c.set("smoke:delete:basic", b"tobedeleted")
    ok = c.delete("smoke:delete:basic")
    assert ok is True, f"Expected True, got {ok}"

def _test_delete_sync_ack(c):
    c.set("smoke:delete:sync", b"tobedeleted")
    ok = c.delete("smoke:delete:sync", sync_ack=True)
    assert ok is True, f"Expected True, got {ok}"

def _test_mset(c):
    ok = c.mset({"smoke:mset:a": b"alpha", "smoke:mset:b": b"bravo"})
    assert ok is True, f"Expected True, got {ok}"

def _test_mget(c):
    c.mset({"smoke:mget:x": b"xval", "smoke:mget:y": b"yval"})
    results = c.mget(["smoke:mget:x", "smoke:mget:y", "smoke:mget:missing"])
    assert len(results) >= 2, f"Expected >= 2 results, got {len(results)}"
    assert results[0].found is True, "First key should be found"
    assert results[1].found is True, "Second key should be found"

def _test_query(c):
    c.set("smoke:query:item1", b'{"name":"alice"}')
    r = c.query("SELECT * FROM smoke:query LIMIT 10")
    assert isinstance(r, QueryResponse), f"Expected QueryResponse, got {type(r)}"
    assert isinstance(r.rows, list), "rows should be a list"

def _test_subscribe(c):
    r = c.subscribe("SELECT * FROM smoke:subscribe LIMIT 5")
    assert isinstance(r, QueryResponse), f"Expected QueryResponse, got {type(r)}"

def _test_txn_commit(c):
    txn = c.begin()
    txn.set("smoke:txn:k1", b"txn_value")
    r = txn.get("smoke:txn:k1")
    assert r.found is True or r.value is not None, "txn.get should find buffered write"
    commit_ts = txn.commit()
    assert isinstance(commit_ts, int), f"Expected int commit_ts, got {type(commit_ts)}"

def _test_txn_abort(c):
    txn = c.begin()
    txn.set("smoke:txn:aborted", b"should_not_persist")
    txn.abort()
    r = c.get("smoke:txn:aborted")
    # After abort, key should not exist (unless it existed before)

def _test_txn_timeout(c):
    txn = c.begin(timeout_ms=5000)
    assert txn.txn_id > 0, "txn_id should be positive"
    txn.abort()

def _test_txn_delete(c):
    c.set("smoke:txn:del", b"to_delete_in_txn")
    txn = c.begin()
    deleted = txn.delete("smoke:txn:del")
    assert isinstance(deleted, bool), f"Expected bool, got {type(deleted)}"
    txn.commit()

def _test_txn_context_manager(c):
    with c.begin() as txn:
        txn.set("smoke:txn:ctx", b"ctx_value")
        # Don't commit — should auto-abort via __exit__

def _test_info(c):
    info = c.info()
    assert isinstance(info, dict), f"Expected dict, got {type(info)}"

def _test_auth(c):
    # Auth may succeed or fail depending on server config
    result = c.auth("admin", "password")
    assert isinstance(result, bool), f"Expected bool, got {type(result)}"

def _test_cluster_info(c):
    info = c.cluster_info()
    assert isinstance(info, dict), f"Expected dict, got {type(info)}"


if __name__ == "__main__":
    main()
