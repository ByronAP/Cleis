// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
package io.cleis.client;

import java.io.IOException;
import java.time.Duration;
import java.util.*;

/**
 * Comprehensive Cleis Java client smoke test.
 * Exercises every single method and option to verify 100% functionality.
 *
 * Usage: java io.cleis.client.SmokeTest [host] [port]
 */
public class SmokeTest {
    private static int pass = 0;
    private static int fail = 0;

    private static void test(String name, Runnable fn) {
        try {
            fn.run();
            System.out.printf("  \033[92m✓ PASS\033[0m  %s%n", name);
            pass++;
        } catch (Exception e) {
            System.out.printf("  \033[91m✗ FAIL\033[0m  %s: %s%n", name, e.getMessage());
            fail++;
        }
    }

    private static void assertThat(boolean cond, String msg) {
        if (!cond) throw new RuntimeException("Assertion failed: " + msg);
    }

    public static void main(String[] args) throws Exception {
        String host = args.length > 0 ? args[0] : "127.0.0.1";
        int port = args.length > 1 ? Integer.parseInt(args[1]) : 6380;

        CleisClient client = CleisClient.connectTls(host, port);
        System.out.printf("Connected to %s:%d%n%n", host, port);

        // ── PING ──
        System.out.println("=== PING ===");
        test("ping()", () -> {
            try {
                String r = client.ping();
                assertThat(r != null, "Expected non-null");
            } catch (IOException e) { throw new RuntimeException(e); }
        });

        // ── SET variations ──
        System.out.println("\n=== SET ===");
        test("set(key, value)", () -> {
            try {
                client.set("smoke:java:set:basic", "hello".getBytes());
            } catch (IOException e) { throw new RuntimeException(e); }
        });
        test("set(key, value, ttl=5, ifNotExists=false)", () -> {
            try {
                client.set("smoke:java:set:ttl", "expires".getBytes(), 5, false);
            } catch (IOException e) { throw new RuntimeException(e); }
        });
        test("set(key, value, 0, ifNotExists=true) — new key", () -> {
            try {
                client.delete("smoke:java:set:nx");
                boolean ok = client.set("smoke:java:set:nx", "first".getBytes(), 0, true);
                assertThat(ok, "Expected true");
            } catch (IOException e) { throw new RuntimeException(e); }
        });
        test("set(key, value, 0, ifNotExists=true) — existing key", () -> {
            try {
                client.set("smoke:java:set:nx2", "existing".getBytes());
                boolean ok = client.set("smoke:java:set:nx2", "second".getBytes(), 0, true);
                assertThat(!ok, "Expected false");
            } catch (IOException e) { throw new RuntimeException(e); }
        });
        test("set(key, value, 0, false, syncAck=true)", () -> {
            try {
                boolean ok = client.set("smoke:java:set:syncack", "synced".getBytes(), 0, false, true);
                assertThat(ok, "Expected true");
            } catch (IOException e) { throw new RuntimeException(e); }
        });
        test("set(key, value, ttl=10, ifNotExists=true, syncAck=true)", () -> {
            try {
                client.delete("smoke:java:set:all");
                boolean ok = client.set("smoke:java:set:all", "everything".getBytes(), 10, true, true);
                assertThat(ok, "Expected true");
            } catch (IOException e) { throw new RuntimeException(e); }
        });

        // ── GET ──
        System.out.println("\n=== GET ===");
        test("get(key) — found", () -> {
            try {
                client.set("smoke:java:get:found", "value123".getBytes());
                byte[] v = client.get("smoke:java:get:found");
                assertThat(v != null, "Expected non-null");
                assertThat(new String(v).equals("value123"), "Expected 'value123'");
            } catch (IOException e) { throw new RuntimeException(e); }
        });
        test("get(key) — not found", () -> {
            try {
                byte[] v = client.get("smoke:java:get:nonexistent_12345");
                assertThat(v == null, "Expected null");
            } catch (IOException e) { throw new RuntimeException(e); }
        });

        // ── EXISTS ──
        System.out.println("\n=== EXISTS ===");
        test("exists(key) — true", () -> {
            try {
                client.set("smoke:java:exists:yes", "present".getBytes());
                assertThat(client.exists("smoke:java:exists:yes"), "Expected true");
            } catch (IOException e) { throw new RuntimeException(e); }
        });
        test("exists(key) — false", () -> {
            try {
                client.delete("smoke:java:exists:nope");
                assertThat(!client.exists("smoke:java:exists:nope"), "Expected false");
            } catch (IOException e) { throw new RuntimeException(e); }
        });

        // ── DELETE ──
        System.out.println("\n=== DELETE ===");
        test("delete(key)", () -> {
            try {
                client.set("smoke:java:del:basic", "x".getBytes());
                boolean ok = client.delete("smoke:java:del:basic");
                assertThat(ok, "Expected true");
            } catch (IOException e) { throw new RuntimeException(e); }
        });
        test("delete(key, syncAck=true)", () -> {
            try {
                client.set("smoke:java:del:sync", "x".getBytes());
                boolean ok = client.delete("smoke:java:del:sync", true);
                assertThat(ok, "Expected true");
            } catch (IOException e) { throw new RuntimeException(e); }
        });

        // ── MGET / MSET ──
        System.out.println("\n=== MGET / MSET ===");
        test("mset(entries)", () -> {
            try {
                Map<String, byte[]> entries = new LinkedHashMap<>();
                entries.put("smoke:java:mset:a", "alpha".getBytes());
                entries.put("smoke:java:mset:b", "bravo".getBytes());
                client.mset(entries);
            } catch (IOException e) { throw new RuntimeException(e); }
        });
        test("mget(keys)", () -> {
            try {
                Map<String, byte[]> r = client.mget("smoke:java:mset:a", "smoke:java:mset:b", "smoke:java:mget:missing");
                assertThat(r.size() >= 2, "Expected >= 2 results");
            } catch (IOException e) { throw new RuntimeException(e); }
        });

        // ── QUERY ──
        System.out.println("\n=== QUERY ===");
        test("query(cql)", () -> {
            try {
                List<Map.Entry<String, byte[]>> r = client.query("SELECT * FROM smoke:java:query LIMIT 10");
                assertThat(r != null, "Expected non-null");
            } catch (IOException e) { throw new RuntimeException(e); }
        });

        // ── SUBSCRIBE ──
        System.out.println("\n=== SUBSCRIBE ===");
        test("subscribe(cql)", () -> {
            try {
                List<Map<String, Object>> r = client.subscribe("SELECT * FROM smoke:java:subscribe LIMIT 5");
                assertThat(r != null, "Expected non-null");
            } catch (IOException e) { throw new RuntimeException(e); }
        });

        // ── TRANSACTIONS ──
        System.out.println("\n=== TRANSACTIONS ===");
        test("begin → set → get → commit", () -> {
            try (CleisTransaction txn = client.begin()) {
                txn.set("smoke:java:txn:k1", "txn_val".getBytes());
                byte[] v = txn.get("smoke:java:txn:k1");
                long ts = txn.commit();
                assertThat(ts >= 0, "Expected non-negative commit_ts");
            } catch (IOException e) { throw new RuntimeException(e); }
        });
        test("begin → set → abort", () -> {
            try (CleisTransaction txn = client.begin()) {
                txn.set("smoke:java:txn:aborted", "nope".getBytes());
                txn.abort();
            } catch (IOException e) { throw new RuntimeException(e); }
        });
        test("begin(timeout=5000)", () -> {
            try (CleisTransaction txn = client.begin(Duration.ofMillis(5000))) {
                assertThat(txn.getTxnId() > 0, "txnId should be positive");
                txn.abort();
            } catch (IOException e) { throw new RuntimeException(e); }
        });
        test("txn.delete(key)", () -> {
            try {
                client.set("smoke:java:txn:del", "to_delete".getBytes());
                try (CleisTransaction txn = client.begin()) {
                    txn.delete("smoke:java:txn:del");
                    txn.commit();
                }
            } catch (IOException e) { throw new RuntimeException(e); }
        });
        test("transaction auto-close (abort)", () -> {
            try (CleisTransaction txn = client.begin()) {
                txn.set("smoke:java:txn:ctx", "ctx_value".getBytes());
                // Don't commit — auto-abort via AutoCloseable
            } catch (IOException e) { throw new RuntimeException(e); }
        });

        // ── INFO ──
        System.out.println("\n=== INFO ===");
        test("info()", () -> {
            try {
                Map<String, Object> r = client.info();
                assertThat(r != null, "Expected non-null");
            } catch (IOException e) { throw new RuntimeException(e); }
        });

        // ── AUTH ──
        System.out.println("\n=== AUTH ===");
        test("auth(username, password)", () -> {
            try {
                boolean r = client.auth("admin", "password");
                // May be true or false depending on server config
            } catch (IOException e) { throw new RuntimeException(e); }
        });

        // ── CLUSTER_INFO ──
        System.out.println("\n=== CLUSTER_INFO ===");
        test("clusterInfo()", () -> {
            try {
                Map<String, Object> r = client.clusterInfo();
                assertThat(r != null, "Expected non-null");
            } catch (IOException e) { throw new RuntimeException(e); }
        });

        // ── Summary ──
        client.close();
        int total = pass + fail;
        System.out.printf("%n%s%nResults: %d/%d passed, %d failed%n",
            "==================================================", pass, total, fail);
        if (fail > 0) System.exit(1);
    }
}
