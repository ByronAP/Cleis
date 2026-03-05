// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
package io.cleis.client;

import org.msgpack.core.MessageBufferPacker;
import org.msgpack.core.MessagePack;

import java.io.IOException;
import java.util.Map;

/**
 * An active MVCC transaction.
 *
 * <pre>
 * CleisTransaction txn = client.begin();
 * try {
 *     txn.set("balance:alice", "100".getBytes());
 *     txn.set("balance:bob", "200".getBytes());
 *     txn.commit();
 * } catch (Exception e) {
 *     txn.abort();
 * }
 * </pre>
 */
public class CleisTransaction implements AutoCloseable {
    private final long txnId;
    private final CleisClient client;
    private boolean completed = false;

    CleisTransaction(long txnId, CleisClient client) {
        this.txnId = txnId;
        this.client = client;
    }

    /** Get the transaction ID. */
    public long getTxnId() {
        return txnId;
    }

    /** Read a key within the transaction's snapshot. */
    public byte[] get(String key) throws IOException {
        byte[] payload = CleisClient.packMap("key", key);
        Frame resp = client.requestInternal(Frame.CMD_TXN_GET, payload, txnId);
        if (resp.code == Frame.RESP_NOT_FOUND) return null;
        if (resp.code != Frame.RESP_OK) throw new CleisServerException(resp.code);
        // Server sends raw value bytes directly as payload
        return resp.payload;
    }

    /** Write a key within the transaction. */
    public void set(String key, byte[] value) throws IOException {
        MessageBufferPacker packer = MessagePack.newDefaultBufferPacker();
        packer.packMapHeader(2);
        packer.packString("key"); packer.packString(key);
        packer.packString("value"); packer.packBinaryHeader(value.length); packer.writePayload(value);
        packer.close();

        Frame resp = client.requestInternal(Frame.CMD_TXN_SET, packer.toByteArray(), txnId);
        if (resp.code != Frame.RESP_OK) throw new CleisServerException(resp.code);
    }

    /** Delete a key within the transaction. */
    public void delete(String key) throws IOException {
        Frame resp = client.requestInternal(Frame.CMD_TXN_DELETE, CleisClient.packMap("key", key), txnId);
        if (resp.code != Frame.RESP_OK) throw new CleisServerException(resp.code);
    }

    /** Commit the transaction. Returns the commit timestamp. */
    public long commit() throws IOException {
        MessageBufferPacker packer = MessagePack.newDefaultBufferPacker();
        packer.packMapHeader(0);
        packer.close();

        Frame resp = client.requestInternal(Frame.CMD_TXN_COMMIT, packer.toByteArray(), txnId);
        if (resp.code != Frame.RESP_OK) throw new CleisServerException(resp.code);
        completed = true;
        Map<String, Object> data = CleisClient.unpackMap(resp.payload);
        return ((Number) data.get("commit_ts")).longValue();
    }

    /** Abort the transaction. */
    public void abort() throws IOException {
        MessageBufferPacker packer = MessagePack.newDefaultBufferPacker();
        packer.packMapHeader(0);
        packer.close();

        client.requestInternal(Frame.CMD_TXN_ABORT, packer.toByteArray(), txnId);
        completed = true;
    }

    @Override
    public void close() throws IOException {
        if (!completed) {
            try { abort(); } catch (IOException ignored) {}
        }
    }
}
