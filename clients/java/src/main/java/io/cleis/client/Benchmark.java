// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
package io.cleis.client;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.*;

/**
 * Benchmark driver for the Cleis Java client.
 *
 * <p>Reads JSON config from a file argument or stdin, runs SET/GET/MIXED/TXN benchmarks,
 * and outputs JSON results to stdout (matching the benchmark harness format).
 *
 * <pre>
 * gradle run --args="config.json"
 * </pre>
 */
public class Benchmark {

    public static void main(String[] args) throws Exception {
        String configJson;
        if (args.length > 0) {
            configJson = new String(Files.readAllBytes(Paths.get(args[0])));
        } else {
            StringBuilder sb = new StringBuilder();
            try (BufferedReader br = new BufferedReader(new InputStreamReader(System.in))) {
                String line;
                while ((line = br.readLine()) != null) sb.append(line);
            }
            configJson = sb.toString();
        }

        String host = parseString(configJson, "host");
        int port = parseInt(configJson, "port");
        int operations = parseInt(configJson, "operations");
        int valueSize = parseInt(configJson, "value_size");
        List<String> benchmarks = parseStringArray(configJson, "benchmarks");

        byte[] value = new byte[valueSize];
        Arrays.fill(value, (byte) 0xAB);

        CleisClient client = CleisClient.connectTls(host, port);
        client.ping();
        err("[bench] Connected to " + host + ":" + port);

        StringBuilder results = new StringBuilder();
        results.append("{\"benchmarks\":{");
        boolean first = true;

        for (String bench : benchmarks) {
            long[] latencies = new long[operations];
            int count = 0;
            int errors = 0;

            if (bench.equals("set")) {
                for (int i = 0; i < operations; i++) {
                    String key = "bench:java:set:" + i;
                    long t0 = System.nanoTime();
                    try {
                        client.set(key, value);
                        latencies[count++] = System.nanoTime() - t0;
                    } catch (Exception e) {
                        errors++;
                        if (errors <= 3) err("[bench] SET error #" + errors + ": " + e.getMessage());
                    }
                }
            } else if (bench.equals("get")) {
                int preload = Math.min(operations, 10000);
                for (int i = 0; i < preload; i++) {
                    client.set("bench:java:get:" + i, value);
                }
                for (int i = 0; i < operations; i++) {
                    String key = "bench:java:get:" + (i % preload);
                    long t0 = System.nanoTime();
                    try {
                        client.get(key);
                        latencies[count++] = System.nanoTime() - t0;
                    } catch (Exception e) {
                        errors++;
                        if (errors <= 3) err("[bench] GET error #" + errors + ": " + e.getMessage());
                    }
                }
            } else if (bench.equals("mixed")) {
                int preload = Math.min(operations, 10000);
                for (int i = 0; i < preload; i++) {
                    client.set("bench:java:mix:" + i, value);
                }
                for (int i = 0; i < operations; i++) {
                    String key = "bench:java:mix:" + (i % preload);
                    long t0 = System.nanoTime();
                    try {
                        if (i % 2 == 0) client.set(key, value);
                        else client.get(key);
                        latencies[count++] = System.nanoTime() - t0;
                    } catch (Exception e) {
                        errors++;
                        if (errors <= 3) err("[bench] MIXED error #" + errors + ": " + e.getMessage());
                    }
                }
            } else if (bench.equals("txn_commit")) {
                for (int i = 0; i < operations; i++) {
                    long t0 = System.nanoTime();
                    try {
                        CleisTransaction txn = client.begin();
                        txn.set("bench:java:txn:" + i, value);
                        txn.commit();
                        latencies[count++] = System.nanoTime() - t0;
                    } catch (Exception e) {
                        errors++;
                        if (errors <= 3) err("[bench] TXN error #" + errors + ": " + e.getMessage());
                    }
                }
            } else if (bench.equals("txn_exec")) {
                for (int i = 0; i < operations; i++) {
                    long t0 = System.nanoTime();
                    try {
                        CleisClient.TxnExecOp op = new CleisClient.TxnExecOp(
                            "set", "bench:java:exec:" + i, value, null
                        );
                        CleisClient.TxnExecResponse resp = client.exec(
                            Collections.singletonList(op), null
                        );
                        if (!resp.ok) throw new RuntimeException("TXN_EXEC response not ok");
                        latencies[count++] = System.nanoTime() - t0;
                    } catch (Exception e) {
                        errors++;
                        if (errors <= 3) err("[bench] TXN_EXEC error #" + errors + ": " + e.getMessage());
                    }
                }
            } else {
                err("[bench] Unknown benchmark: " + bench);
                continue;
            }

            err("[bench] " + bench + " done: " + count + " ok, " + errors + " errors");

            long[] sorted = Arrays.copyOf(latencies, count);
            Arrays.sort(sorted);
            long sum = 0;
            for (int i = 0; i < count; i++) sum += sorted[i];
            double totalS = sum / 1_000_000_000.0;
            double avgUs = count > 0 ? (sum / (double) count) / 1000.0 : 0;

            if (!first) results.append(",");
            first = false;
            results.append("\"").append(bench).append("\":{");
            results.append("\"ops_per_sec\":").append(totalS > 0 ? Math.round(count / totalS) : 0).append(",");
            results.append("\"avg_us\":").append(round1(avgUs)).append(",");
            results.append("\"p50_us\":").append(round1(pct(sorted, count, 0.50))).append(",");
            results.append("\"p99_us\":").append(round1(pct(sorted, count, 0.99))).append(",");
            results.append("\"p999_us\":").append(round1(pct(sorted, count, 0.999))).append(",");
            results.append("\"min_us\":").append(count > 0 ? round1(sorted[0] / 1000.0) : 0).append(",");
            results.append("\"max_us\":").append(count > 0 ? round1(sorted[count - 1] / 1000.0) : 0).append(",");
            results.append("\"total_ops\":").append(count).append(",");
            results.append("\"errors\":").append(errors);
            results.append("}");
        }

        results.append("}}");
        System.out.println(results);
        client.close();
    }

    private static double pct(long[] sorted, int count, double p) {
        if (count == 0) return 0;
        int idx = Math.min((int) Math.floor(count * p), count - 1);
        return sorted[idx] / 1000.0;
    }

    private static double round1(double v) {
        return Math.round(v * 10.0) / 10.0;
    }

    private static void err(String msg) {
        System.err.println(msg);
    }

    // --- Minimal JSON parsing (no external deps) ---

    private static String parseString(String json, String key) {
        int idx = json.indexOf("\"" + key + "\"");
        if (idx < 0) return "";
        idx = json.indexOf(":", idx) + 1;
        int start = json.indexOf("\"", idx) + 1;
        int end = json.indexOf("\"", start);
        return json.substring(start, end);
    }

    private static int parseInt(String json, String key) {
        int idx = json.indexOf("\"" + key + "\"");
        if (idx < 0) return 0;
        idx = json.indexOf(":", idx) + 1;
        StringBuilder sb = new StringBuilder();
        for (int i = idx; i < json.length(); i++) {
            char c = json.charAt(i);
            if (Character.isDigit(c)) sb.append(c);
            else if (sb.length() > 0) break;
        }
        return sb.length() > 0 ? Integer.parseInt(sb.toString()) : 0;
    }

    private static List<String> parseStringArray(String json, String key) {
        int idx = json.indexOf("\"" + key + "\"");
        if (idx < 0) return Collections.emptyList();
        int start = json.indexOf("[", idx) + 1;
        int end = json.indexOf("]", start);
        String arr = json.substring(start, end);
        List<String> result = new ArrayList<>();
        for (String s : arr.split(",")) {
            s = s.trim();
            if (s.startsWith("\"") && s.endsWith("\"")) {
                result.add(s.substring(1, s.length() - 1));
            }
        }
        return result;
    }
}
