// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
package io.cleis.client;

/**
 * A transaction over gRPC transport.
 */
public class GrpcTransaction implements AutoCloseable {
    private final long txnId;
    private final GrpcCleisClient client;
    private boolean completed = false;

    GrpcTransaction(long txnId, GrpcCleisClient client) {
        this.txnId = txnId;
        this.client = client;
    }

    public long getTxnId() { return txnId; }

    public byte[] get(String key) {
        byte[] resp = client.invokeInternal(
                "/cleis.v1.Cleis/TxnGet",
                GrpcCleisClient.ProtoEncode.txnGetRequest(txnId, key));
        return GrpcCleisClient.ProtoDecode.getResponseValue(resp);
    }

    public boolean set(String key, byte[] value) {
        byte[] resp = client.invokeInternal(
                "/cleis.v1.Cleis/TxnSet",
                GrpcCleisClient.ProtoEncode.txnSetRequest(txnId, key, value, 0));
        return GrpcCleisClient.ProtoDecode.boolField1(resp);
    }

    public boolean delete(String key) {
        byte[] resp = client.invokeInternal(
                "/cleis.v1.Cleis/TxnDelete",
                GrpcCleisClient.ProtoEncode.txnDeleteRequest(txnId, key));
        return GrpcCleisClient.ProtoDecode.boolField1(resp);
    }

    public long commit() {
        byte[] resp = client.invokeInternal(
                "/cleis.v1.Cleis/TxnCommit",
                GrpcCleisClient.ProtoEncode.txnCommitRequest(txnId));
        completed = true;
        return GrpcCleisClient.ProtoDecode.varintField1(resp);
    }

    public void abort() {
        client.invokeInternal(
                "/cleis.v1.Cleis/TxnAbort",
                GrpcCleisClient.ProtoEncode.txnAbortRequest(txnId));
        completed = true;
    }

    @Override
    public void close() {
        if (!completed) {
            try { abort(); } catch (Exception ignored) {}
        }
    }
}
