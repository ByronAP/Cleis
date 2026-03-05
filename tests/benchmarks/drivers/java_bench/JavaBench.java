// Cleis Java benchmark driver — standalone file that uses the Cleis Java client.
// Reads JSON config from file arg or stdin, runs SET/GET/mixed/txn benchmarks,
// writes JSON results to stdout.
//
// Build & run: (from clients/java/)
//   gradlew.bat jar
//   java -cp build/libs/cleis-client-*.jar;tests/benchmarks/drivers/java_bench JavaBench config.json
package io.cleis.client;

import java.io.*;
import java.nio.file.*;
import java.util.*;

public class JavaBench {

    static final int MAX_CONSECUTIVE_ERRORS = 50;

    public static void main(String[] args) throws Exception {
        String configJson;
        if (args.length > 0) {
            configJson = Files.readString(Path.of(args[0]));
        } else {
            configJson = new String(System.in.readAllBytes());
        }

        // Minimal JSON parsing (no external deps)
        String host = extractString(configJson, "host");
        int port = extractInt(configJson, "port");
        int operations = extractInt(configJson, "operations");
        int valueSize = extractInt(configJson, "value_size");
        List<String> benchmarks = extractArray(configJson, "benchmarks");

        byte[] value = new byte[valueSize];
        new Random(42).nextBytes(value);

        CleisClient client = CleisClient.connectTls(host, port);
        client.ping();
        System.err.println("[bench] Connected to " + host + ":" + port);

        StringBuilder json = new StringBuilder("{\"benchmarks\":{");
        boolean first = true;

        for (String bench : benchmarks) {
            List<Double> latencies = new ArrayList<>(operations);
            int errors = 0;
            int consecutiveErrors = 0;

            switch (bench) {
                case "set":
                    for (int i = 0; i < operations; i++) {
                        if (consecutiveErrors >= MAX_CONSECUTIVE_ERRORS) break;
                        String key = "bench:java:set:" + i;
                        long t0 = System.nanoTime();
                        try {
                            client.set(key, value);
                            latencies.add((System.nanoTime() - t0) / 1000.0);
                            consecutiveErrors = 0;
                        } catch (Exception e) {
                            errors++;
                            consecutiveErrors++;
                            if (errors <= 3) System.err.println("[bench] SET error #" + errors + ": " + e);
                        }
                    }
                    break;

                case "get":
                    int preloadGet = Math.min(operations, 10000);
                    for (int i = 0; i < preloadGet; i++) {
                        try { client.set("bench:java:get:" + i, value); } catch (Exception ignored) {}
                    }
                    for (int i = 0; i < operations; i++) {
                        if (consecutiveErrors >= MAX_CONSECUTIVE_ERRORS) break;
                        String key = "bench:java:get:" + (i % preloadGet);
                        long t0 = System.nanoTime();
                        try {
                            client.get(key);
                            latencies.add((System.nanoTime() - t0) / 1000.0);
                            consecutiveErrors = 0;
                        } catch (Exception e) {
                            errors++;
                            consecutiveErrors++;
                            if (errors <= 3) System.err.println("[bench] GET error #" + errors + ": " + e);
                        }
                    }
                    break;

                case "mixed":
                    int preloadMix = Math.min(operations, 10000);
                    for (int i = 0; i < preloadMix; i++) {
                        try { client.set("bench:java:mix:" + i, value); } catch (Exception ignored) {}
                    }
                    for (int i = 0; i < operations; i++) {
                        if (consecutiveErrors >= MAX_CONSECUTIVE_ERRORS) break;
                        String key = "bench:java:mix:" + (i % preloadMix);
                        long t0 = System.nanoTime();
                        try {
                            if (i % 2 == 0) client.set(key, value);
                            else client.get(key);
                            latencies.add((System.nanoTime() - t0) / 1000.0);
                            consecutiveErrors = 0;
                        } catch (Exception e) {
                            errors++;
                            consecutiveErrors++;
                            if (errors <= 3) System.err.println("[bench] MIXED error #" + errors + ": " + e);
                        }
                    }
                    break;

                case "txn_commit":
                    for (int i = 0; i < operations; i++) {
                        if (consecutiveErrors >= MAX_CONSECUTIVE_ERRORS) break;
                        long t0 = System.nanoTime();
                        try {
                            CleisTransaction txn = client.begin();
                            txn.set("bench:java:txn:" + i, value);
                            txn.commit();
                            latencies.add((System.nanoTime() - t0) / 1000.0);
                            consecutiveErrors = 0;
                        } catch (Exception e) {
                            errors++;
                            consecutiveErrors++;
                            if (errors <= 3) System.err.println("[bench] TXN error #" + errors + ": " + e);
                        }
                    }
                    break;

                case "txn_exec":
                    for (int i = 0; i < operations; i++) {
                        if (consecutiveErrors >= MAX_CONSECUTIVE_ERRORS) break;
                        long t0 = System.nanoTime();
                        try {
                            CleisClient.TxnExecOp op = new CleisClient.TxnExecOp(
                                "set", "bench:java:exec:" + i, value, null
                            );
                            CleisClient.TxnExecResponse resp = client.exec(Collections.singletonList(op), null);
                            if (!resp.ok) throw new Exception("TXN_EXEC response not ok");
                            latencies.add((System.nanoTime() - t0) / 1000.0);
                            consecutiveErrors = 0;
                        } catch (Exception e) {
                            errors++;
                            consecutiveErrors++;
                            if (errors <= 3) System.err.println("[bench] TXN_EXEC error #" + errors + ": " + e);
                        }
                    }
                    break;
            }

            if (consecutiveErrors >= MAX_CONSECUTIVE_ERRORS) {
                System.err.println("[bench] " + bench + " ABORTED after " + MAX_CONSECUTIVE_ERRORS + " consecutive errors");
            }
            System.err.println("[bench] " + bench + " done: " + latencies.size() + " ok, " + errors + " errors");

            Collections.sort(latencies);
            double sum = latencies.stream().mapToDouble(Double::doubleValue).sum();
            double totalS = sum / 1_000_000.0;
            double avg = latencies.isEmpty() ? 0 : sum / latencies.size();
            int n = latencies.size();

            if (!first) json.append(",");
            first = false;
            json.append("\"").append(bench).append("\":{");
            json.append("\"ops_per_sec\":").append(totalS > 0 ? (int)(n / totalS) : 0);
            json.append(",\"avg_us\":").append(round1(avg));
            json.append(",\"p50_us\":").append(n > 0 ? round1(latencies.get(pctl(n, 0.50))) : 0);
            json.append(",\"p99_us\":").append(n > 0 ? round1(latencies.get(pctl(n, 0.99))) : 0);
            json.append(",\"p999_us\":").append(n > 0 ? round1(latencies.get(pctl(n, 0.999))) : 0);
            json.append(",\"min_us\":").append(n > 0 ? round1(latencies.get(0)) : 0);
            json.append(",\"max_us\":").append(n > 0 ? round1(latencies.get(n - 1)) : 0);
            json.append(",\"total_ops\":").append(n);
            json.append(",\"errors\":").append(errors);
            json.append("}");
        }

        json.append("}}");
        System.out.println(json);
        client.close();
    }

    static int pctl(int n, double p) {
        return Math.min((int)(n * p), n - 1);
    }

    static double round1(double v) {
        return Math.round(v * 10.0) / 10.0;
    }

    // Minimal JSON helpers (no library deps)
    static String extractString(String json, String key) {
        int idx = json.indexOf("\"" + key + "\"");
        if (idx < 0) return "";
        int start = json.indexOf("\"", idx + key.length() + 2) + 1;
        int end = json.indexOf("\"", start);
        return json.substring(start, end);
    }

    static int extractInt(String json, String key) {
        int idx = json.indexOf("\"" + key + "\"");
        if (idx < 0) return 0;
        int colon = json.indexOf(":", idx);
        StringBuilder sb = new StringBuilder();
        for (int i = colon + 1; i < json.length(); i++) {
            char c = json.charAt(i);
            if (Character.isDigit(c)) sb.append(c);
            else if (sb.length() > 0) break;
        }
        return Integer.parseInt(sb.toString());
    }

    static List<String> extractArray(String json, String key) {
        int idx = json.indexOf("\"" + key + "\"");
        if (idx < 0) return List.of();
        int start = json.indexOf("[", idx);
        int end = json.indexOf("]", start);
        String inner = json.substring(start + 1, end);
        List<String> result = new ArrayList<>();
        for (String s : inner.split(",")) {
            s = s.trim().replace("\"", "");
            if (!s.isEmpty()) result.add(s);
        }
        return result;
    }
}
