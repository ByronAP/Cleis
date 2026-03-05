// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
package io.cleis.client;

import org.msgpack.core.MessageBufferPacker;
import org.msgpack.core.MessagePack;
import org.msgpack.core.MessageUnpacker;
import org.msgpack.value.Value;
import org.msgpack.value.ValueFactory;

import javax.net.ssl.*;
import java.io.*;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.security.cert.X509Certificate;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Official Java/Kotlin client for the Cleis distributed key-value store.
 *
 * <p>Supports the CleisBin binary protocol over TCP for maximum performance.
 *
 * <pre>
 * try (CleisClient client = CleisClient.connect("127.0.0.1", 6380)) {
 *     client.set("user:1", "alice".getBytes());
 *     byte[] value = client.get("user:1");
 * }
 * </pre>
 */
public class CleisClient implements AutoCloseable {
    private final Socket socket;
    private final DataInputStream in;
    private final OutputStream out;
    private final AtomicLong nextId = new AtomicLong(1);
    private final Object lock = new Object();

    private CleisClient(Socket socket) throws IOException {
        this.socket = socket;
        this.in = new DataInputStream(new BufferedInputStream(socket.getInputStream()));
        // SSLSocket handles its own buffering — don't wrap with BufferedOutputStream
        if (socket instanceof javax.net.ssl.SSLSocket) {
            this.out = socket.getOutputStream();
        } else {
            this.out = new BufferedOutputStream(socket.getOutputStream());
        }
    }

    /** Connect to a Cleis server (plaintext). */
    public static CleisClient connect(String host, int port) throws IOException {
        return connect(host, port, Duration.ofSeconds(30));
    }

    /** Connect with a custom timeout (plaintext). */
    public static CleisClient connect(String host, int port, Duration timeout) throws IOException {
        Socket sock = new Socket();
        sock.setTcpNoDelay(true);
        sock.connect(new InetSocketAddress(host, port), (int) timeout.toMillis());
        return new CleisClient(sock);
    }

    /** Connect to a Cleis server with TLS (default — accepts self-signed certs). */
    public static CleisClient connectTls(String host, int port) throws Exception {
        return connectTls(host, port, Duration.ofSeconds(30));
    }

    /** Connect with TLS and a custom timeout. */
    public static CleisClient connectTls(String host, int port, Duration timeout) throws Exception {
        // Trust-all manager for self-signed certificates
        TrustManager[] trustAll = new TrustManager[] {
            new X509TrustManager() {
                public X509Certificate[] getAcceptedIssuers() { return new X509Certificate[0]; }
                public void checkClientTrusted(X509Certificate[] certs, String authType) {}
                public void checkServerTrusted(X509Certificate[] certs, String authType) {}
            }
        };
        SSLContext ctx = SSLContext.getInstance("TLS");
        ctx.init(null, trustAll, new java.security.SecureRandom());
        SSLSocketFactory factory = ctx.getSocketFactory();

        Socket raw = new Socket();
        raw.setTcpNoDelay(true);
        raw.connect(new InetSocketAddress(host, port), (int) timeout.toMillis());

        SSLSocket ssl = (SSLSocket) factory.createSocket(raw, host, port, true);
        ssl.startHandshake();
        return new CleisClient(ssl);
    }

    @Override
    public void close() throws IOException {
        socket.close();
    }

    private Frame request(int cmd, byte[] payload, Long txnId) throws IOException {
        return request(cmd, payload, txnId, 0);
    }

    private Frame request(int cmd, byte[] payload, Long txnId, int extraFlags) throws IOException {
        long corrId = nextId.getAndIncrement();
        Frame req = new Frame(corrId, extraFlags, cmd, txnId, payload);
        synchronized (lock) {
            out.write(req.encode());
            out.flush();
            return Frame.decode(in);
        }
    }

    private void check(Frame resp) {
        if (resp.code != Frame.RESP_OK && resp.code != Frame.RESP_NOT_FOUND) {
            throw new CleisServerException(resp.code);
        }
    }

    // ── KV Operations ────────────────────────────────────────────────

    /** Get the value of a key. Returns null if not found. */
    public byte[] get(String key) throws IOException {
        byte[] payload = packMap("key", key);
        Frame resp = request(Frame.CMD_GET, payload, null);
        if (resp.code == Frame.RESP_NOT_FOUND) return null;
        check(resp);
        // Server sends raw value bytes directly as payload
        return resp.payload;
    }

    /** Set a key-value pair. */
    public void set(String key, byte[] value) throws IOException {
        set(key, value, 0, false);
    }

    /** Set with TTL, if-not-exists, and sync-ack options. */
    public boolean set(String key, byte[] value, long ttlSeconds, boolean ifNotExists, boolean syncAck) throws IOException {
        MessageBufferPacker packer = MessagePack.newDefaultBufferPacker();
        int fieldCount = 2; // key + value
        if (ttlSeconds > 0) fieldCount++;
        if (ifNotExists) fieldCount++;
        packer.packMapHeader(fieldCount);
        packer.packString("key"); packer.packString(key);
        packer.packString("value"); packer.packBinaryHeader(value.length); packer.writePayload(value);
        if (ttlSeconds > 0) { packer.packString("ttl_seconds"); packer.packLong(ttlSeconds); }
        if (ifNotExists) { packer.packString("if_not_exists"); packer.packBoolean(true); }
        packer.close();

        Frame resp = request(Frame.CMD_SET, packer.toByteArray(), null, syncAck ? Frame.FLAG_SYNC_ACK : 0);
        if (resp.code == Frame.RESP_ALREADY_EXISTS) return false;
        check(resp);
        return true;
    }

    /** Set with TTL and if-not-exists options (no sync ack). */
    public boolean set(String key, byte[] value, long ttlSeconds, boolean ifNotExists) throws IOException {
        return set(key, value, ttlSeconds, ifNotExists, false);
    }

    /** Delete a key with sync-ack option. */
    public boolean delete(String key, boolean syncAck) throws IOException {
        Frame resp = request(Frame.CMD_DELETE, packMap("key", key), null, syncAck ? Frame.FLAG_SYNC_ACK : 0);
        check(resp);
        Map<String, Object> data = unpackMap(resp.payload);
        Object v = data.get("deleted");
        return v instanceof Boolean && (Boolean) v;
    }

    /** Delete a key (no sync ack). Returns true if the key existed. */
    public boolean delete(String key) throws IOException {
        return delete(key, false);
    }

    /** Check if a key exists. */
    public boolean exists(String key) throws IOException {
        Frame resp = request(Frame.CMD_EXISTS, packMap("key", key), null);
        check(resp);
        Map<String, Object> data = unpackMap(resp.payload);
        Object v = data.get("exists");
        return v instanceof Boolean && (Boolean) v;
    }

    // ── Query Operations ─────────────────────────────────────────────

    /** Execute a CQL query. */
    public List<Map.Entry<String, byte[]>> query(String cql) throws IOException {
        Frame resp = request(Frame.CMD_QUERY, packMap("cql", cql), null);
        check(resp);
        // Parse rows from response
        Map<String, Object> data = unpackMap(resp.payload);
        List<Map.Entry<String, byte[]>> rows = new ArrayList<>();
        Object rawRows = data.get("rows");
        if (rawRows instanceof List) {
            for (Object row : (List<?>) rawRows) {
                if (row instanceof Map) {
                    @SuppressWarnings("unchecked")
                    Map<String, Object> rowMap = (Map<String, Object>) row;
                    String k = (String) rowMap.get("key");
                    byte[] v = rowMap.get("value") instanceof byte[] ? (byte[]) rowMap.get("value") : null;
                    rows.add(new AbstractMap.SimpleEntry<>(k, v));
                }
            }
        }
        return rows;
    }

    // ── Transaction Operations ───────────────────────────────────────

    /** Begin a new MVCC transaction. */
    public CleisTransaction begin() throws IOException {
        return begin(Duration.ofSeconds(30));
    }

    /** Begin with a custom timeout. */
    public CleisTransaction begin(Duration timeout) throws IOException {
        MessageBufferPacker packer = MessagePack.newDefaultBufferPacker();
        packer.packMapHeader(1);
        packer.packString("timeout_ms"); packer.packLong(timeout.toMillis());
        packer.close();

        Frame resp = request(Frame.CMD_TXN_BEGIN, packer.toByteArray(), null);
        check(resp);
        Map<String, Object> data = unpackMap(resp.payload);
        long txnId = ((Number) data.get("txn_id")).longValue();
        return new CleisTransaction(txnId, this);
    }

    // ── TxnExec Types & Operations ───────────────────────────────────

    public static class TxnExecOp {
        public final String op;
        public final String key;
        public final byte[] value;
        public final Long ttlSeconds;

        public TxnExecOp(String op, String key, byte[] value, Long ttlSeconds) {
            this.op = op;
            this.key = key;
            this.value = value;
            this.ttlSeconds = ttlSeconds;
        }
    }

    public static class TxnExecOpResult {
        public final int index;
        public final boolean ok;
        public final String error;

        public TxnExecOpResult(int index, boolean ok, String error) {
            this.index = index;
            this.ok = ok;
            this.error = error;
        }
    }

    public static class TxnExecResponse {
        public final long commitTs;
        public final boolean ok;
        public final List<TxnExecOpResult> results;

        public TxnExecResponse(long commitTs, boolean ok, List<TxnExecOpResult> results) {
            this.commitTs = commitTs;
            this.ok = ok;
            this.results = results;
        }
    }

    /** Execute multiple operations atomically in one round-trip. */
    @SuppressWarnings("unchecked")
    public TxnExecResponse exec(List<TxnExecOp> ops, String onError) throws IOException {
        MessageBufferPacker packer = MessagePack.newDefaultBufferPacker();
        int fields = 1;
        if (onError != null) fields++;
        packer.packMapHeader(fields);

        packer.packString("ops");
        packer.packArrayHeader(ops.size());
        for (TxnExecOp op : ops) {
            int opFields = 2; // op, key
            if (op.value != null) opFields++;
            if (op.ttlSeconds != null) opFields++;
            packer.packMapHeader(opFields);
            packer.packString("op"); packer.packString(op.op);
            packer.packString("key"); packer.packString(op.key);
            if (op.value != null) {
                packer.packString("value");
                packer.packBinaryHeader(op.value.length);
                packer.writePayload(op.value);
            }
            if (op.ttlSeconds != null) {
                packer.packString("ttl_seconds");
                packer.packLong(op.ttlSeconds);
            }
        }

        if (onError != null) {
            packer.packString("on_error");
            packer.packString(onError);
        }
        packer.close();

        Frame resp = request(Frame.CMD_TXN_EXEC, packer.toByteArray(), null);
        check(resp);
        Map<String, Object> data = unpackMap(resp.payload);

        long commitTs = data.containsKey("commit_ts") ? ((Number) data.get("commit_ts")).longValue() : 0;
        boolean ok = data.containsKey("ok") && (Boolean) data.get("ok");

        List<TxnExecOpResult> results = new ArrayList<>();
        Object rawResults = data.get("results");
        if (rawResults instanceof List) {
            for (Object item : (List<?>) rawResults) {
                if (item instanceof Map) {
                    Map<String, Object> resultMap = (Map<String, Object>) item;
                    int index = resultMap.containsKey("index") ? ((Number) resultMap.get("index")).intValue() : 0;
                    boolean resOk = resultMap.containsKey("ok") && (Boolean) resultMap.get("ok");
                    String error = (String) resultMap.get("error");
                    results.add(new TxnExecOpResult(index, resOk, error));
                }
            }
        }

        return new TxnExecResponse(commitTs, ok, results);
    }

    // ── Admin Operations ─────────────────────────────────────────────

    /** Ping the server. */
    public String ping() throws IOException {
        Frame resp = request(Frame.CMD_PING, packMap(), null);
        check(resp);
        Map<String, Object> data = unpackMap(resp.payload);
        Object v = data.get("pong");
        return v instanceof String ? (String) v : "";
    }

    /** Multi-get: retrieve multiple keys at once. */
    @SuppressWarnings("unchecked")
    public Map<String, byte[]> mget(String... keys) throws IOException {
        MessageBufferPacker packer = MessagePack.newDefaultBufferPacker();
        packer.packMapHeader(1);
        packer.packString("keys");
        packer.packArrayHeader(keys.length);
        for (String k : keys) packer.packString(k);
        packer.close();
        Frame resp = request(Frame.CMD_MGET, packer.toByteArray(), null);
        check(resp);
        Map<String, Object> data = unpackMap(resp.payload);
        Object vals = data.get("values");
        Map<String, byte[]> result = new LinkedHashMap<>();
        if (vals instanceof List) {
            List<Object> list = (List<Object>) vals;
            for (int i = 0; i < list.size() && i < keys.length; i++) {
                Object item = list.get(i);
                if (item instanceof Map) {
                    Map<String, Object> entry = (Map<String, Object>) item;
                    Object foundFlag = entry.get("found");
                    boolean found = foundFlag instanceof Boolean && (Boolean) foundFlag;
                    if (found) {
                        Object v = entry.get("value");
                        if (v instanceof byte[]) result.put(keys[i], (byte[]) v);
                    }
                }
            }
        }
        return result;
    }

    /** Multi-set: store multiple key-value pairs atomically. */
    public void mset(Map<String, byte[]> entries) throws IOException {
        MessageBufferPacker packer = MessagePack.newDefaultBufferPacker();
        packer.packMapHeader(1);
        packer.packString("entries");
        packer.packArrayHeader(entries.size());
        for (Map.Entry<String, byte[]> e : entries.entrySet()) {
            packer.packMapHeader(3);
            packer.packString("key"); packer.packString(e.getKey());
            packer.packString("value"); packer.packBinaryHeader(e.getValue().length); packer.writePayload(e.getValue());
            packer.packString("ttl_seconds"); packer.packLong(0);
        }
        packer.close();
        Frame resp = request(Frame.CMD_MSET, packer.toByteArray(), null);
        check(resp);
    }

    /** Subscribe to a CQL query. Returns the initial result snapshot. */
    @SuppressWarnings("unchecked")
    public List<Map<String, Object>> subscribe(String cql) throws IOException {
        MessageBufferPacker packer = MessagePack.newDefaultBufferPacker();
        packer.packMapHeader(1);
        packer.packString("cql"); packer.packString(cql);
        packer.close();
        Frame resp = request(Frame.CMD_SUBSCRIBE, packer.toByteArray(), null);
        check(resp);
        Map<String, Object> data = unpackMap(resp.payload);
        Object rows = data.get("rows");
        if (rows instanceof List) return (List<Map<String, Object>>) rows;
        return Collections.emptyList();
    }

    /** Return server information (version, uptime, memory, etc.). */
    public Map<String, Object> info() throws IOException {
        Frame resp = request(Frame.CMD_INFO, packMap(), null);
        check(resp);
        return unpackMap(resp.payload);
    }

    /** Authenticate this connection. Returns true on success. */
    public boolean auth(String username, String password) throws IOException {
        MessageBufferPacker packer = MessagePack.newDefaultBufferPacker();
        packer.packMapHeader(2);
        packer.packString("username"); packer.packString(username);
        packer.packString("password"); packer.packString(password);
        packer.close();
        Frame resp = request(Frame.CMD_AUTH, packer.toByteArray(), null);
        if (resp.code == Frame.RESP_AUTH_FAILED) return false;
        check(resp);
        return true;
    }

    /** Return cluster topology information. */
    public Map<String, Object> clusterInfo() throws IOException {
        Frame resp = request(Frame.CMD_CLUSTER_INFO, packMap(), null);
        check(resp);
        return unpackMap(resp.payload);
    }


    // ── Internal helpers ─────────────────────────────────────────────

    Frame requestInternal(int cmd, byte[] payload, Long txnId) throws IOException {
        return request(cmd, payload, txnId);
    }

    static byte[] packMap(String... kvPairs) throws IOException {
        MessageBufferPacker packer = MessagePack.newDefaultBufferPacker();
        packer.packMapHeader(kvPairs.length / 2);
        for (int i = 0; i < kvPairs.length; i += 2) {
            packer.packString(kvPairs[i]);
            packer.packString(kvPairs[i + 1]);
        }
        packer.close();
        return packer.toByteArray();
    }

    @SuppressWarnings("unchecked")
    static Map<String, Object> unpackMap(byte[] data) throws IOException {
        MessageUnpacker unpacker = MessagePack.newDefaultUnpacker(data);
        Value val = unpacker.unpackValue();
        unpacker.close();
        return valueToMap(val);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> valueToMap(Value val) {
        if (!val.isMapValue()) return Collections.emptyMap();
        Map<String, Object> result = new LinkedHashMap<>();
        val.asMapValue().map().forEach((k, v) -> {
            String key = k.asStringValue().asString();
            if (v.isStringValue()) result.put(key, v.asStringValue().asString());
            else if (v.isBinaryValue()) result.put(key, v.asBinaryValue().asByteArray());
            else if (v.isIntegerValue()) result.put(key, v.asIntegerValue().asLong());
            else if (v.isBooleanValue()) result.put(key, v.asBooleanValue().getBoolean());
            else if (v.isArrayValue()) {
                List<Object> list = new ArrayList<>();
                v.asArrayValue().forEach(item -> {
                    if (item.isMapValue()) list.add(valueToMap(item));
                    else if (item.isNilValue()) list.add(null);
                    else list.add(item.toString());
                });
                result.put(key, list);
            } else if (v.isNilValue()) result.put(key, null);
            else result.put(key, v.toString());
        });
        return result;
    }
}
