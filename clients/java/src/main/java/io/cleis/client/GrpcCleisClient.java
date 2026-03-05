// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
package io.cleis.client;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;

import io.grpc.CallOptions;
import io.grpc.Channel;
import io.grpc.ClientCall;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.MethodDescriptor;
import io.grpc.stub.ClientCalls;

/**
 * gRPC transport for the Cleis Java client.
 *
 * <p>Uses hand-rolled protobuf encoding matching cleis.proto field numbers
 * so that no code generation is required.
 *
 * <pre>
 * try (GrpcCleisClient client = GrpcCleisClient.connect("127.0.0.1", 6381)) {
 *     client.set("user:1", "alice".getBytes());
 *     byte[] value = client.get("user:1");
 * }
 * </pre>
 */
public class GrpcCleisClient implements AutoCloseable {

    private final ManagedChannel channel;

    private GrpcCleisClient(ManagedChannel channel) {
        this.channel = channel;
    }

    /** Connect to a Cleis server via gRPC. */
    public static GrpcCleisClient connect(String host, int port) {
        ManagedChannel ch = ManagedChannelBuilder.forAddress(host, port)
                .usePlaintext()
                .build();
        return new GrpcCleisClient(ch);
    }

    /** Connect with TLS. */
    public static GrpcCleisClient connectTls(String host, int port) {
        ManagedChannel ch = ManagedChannelBuilder.forAddress(host, port)
                .build();
        return new GrpcCleisClient(ch);
    }

    @Override
    public void close() {
        channel.shutdown();
        try { channel.awaitTermination(5, TimeUnit.SECONDS); } catch (InterruptedException ignored) {}
    }

    private byte[] invoke(String fullMethod, byte[] request) {
        String[] parts = fullMethod.split("/");
        String serviceName = parts[1];
        String methodName = parts[2];

        MethodDescriptor<byte[], byte[]> md = MethodDescriptor.<byte[], byte[]>newBuilder()
                .setType(MethodDescriptor.MethodType.UNARY)
                .setFullMethodName(fullMethod.substring(1)) // strip leading /
                .setRequestMarshaller(ByteArrayMarshaller.INSTANCE)
                .setResponseMarshaller(ByteArrayMarshaller.INSTANCE)
                .build();

        return ClientCalls.blockingUnaryCall(channel, md, CallOptions.DEFAULT, request);
    }

    // ── KV Operations ────────────────────────────────────────────────

    /** Get a key via gRPC. Returns null if not found. */
    public byte[] get(String key) {
        byte[] resp = invoke("/cleis.v1.Cleis/Get", ProtoEncode.getRequest(key));
        return ProtoDecode.getResponseValue(resp);
    }

    /** Set a key-value pair via gRPC. */
    public boolean set(String key, byte[] value) {
        byte[] resp = invoke("/cleis.v1.Cleis/Set", ProtoEncode.setRequest(key, value, 0, false));
        return ProtoDecode.boolField1(resp);
    }

    /** Delete a key via gRPC. */
    public boolean delete(String key) {
        byte[] resp = invoke("/cleis.v1.Cleis/Delete", ProtoEncode.getRequest(key));
        return ProtoDecode.boolField1(resp);
    }

    /** Execute a CQL query via gRPC. */
    public byte[] query(String cql) {
        return invoke("/cleis.v1.Cleis/Query", ProtoEncode.queryRequest(cql));
    }

    /** Begin a transaction via gRPC. */
    public GrpcTransaction begin() {
        return begin(Duration.ofSeconds(30));
    }

    public GrpcTransaction begin(Duration timeout) {
        byte[] resp = invoke("/cleis.v1.Cleis/TxnBegin",
                ProtoEncode.txnBeginRequest(timeout.toMillis()));
        long txnId = ProtoDecode.varintField1(resp);
        return new GrpcTransaction(txnId, this);
    }

    // Used by GrpcTransaction
    byte[] invokeInternal(String method, byte[] request) {
        return invoke(method, request);
    }

    // ── Byte array marshaller ────────────────────────────────────────

    private enum ByteArrayMarshaller implements io.grpc.MethodDescriptor.Marshaller<byte[]> {
        INSTANCE;

        @Override
        public java.io.InputStream stream(byte[] value) {
            return new java.io.ByteArrayInputStream(value);
        }

        @Override
        public byte[] parse(java.io.InputStream stream) {
            try {
                return stream.readAllBytes();
            } catch (IOException e) {
                throw new RuntimeException(e);
            }
        }
    }

    // ── Minimal protobuf encoding ────────────────────────────────────

    static class ProtoEncode {
        static byte[] varint(long v) {
            java.io.ByteArrayOutputStream out = new java.io.ByteArrayOutputStream();
            while (v > 0x7F) {
                out.write((int)(v & 0x7F) | 0x80);
                v >>>= 7;
            }
            out.write((int)(v & 0x7F));
            return out.toByteArray();
        }

        static byte[] fieldString(int field, String s) {
            byte[] data = s.getBytes(java.nio.charset.StandardCharsets.UTF_8);
            byte[] tag = varint((long)field << 3 | 2);
            byte[] len = varint(data.length);
            return concat(tag, len, data);
        }

        static byte[] fieldBytes(int field, byte[] b) {
            byte[] tag = varint((long)field << 3 | 2);
            byte[] len = varint(b.length);
            return concat(tag, len, b);
        }

        static byte[] fieldVarint(int field, long v) {
            if (v == 0) return new byte[0];
            return concat(varint((long)field << 3), varint(v));
        }

        static byte[] getRequest(String key) { return fieldString(1, key); }
        static byte[] queryRequest(String cql) { return fieldString(1, cql); }
        static byte[] txnBeginRequest(long ms) { return fieldVarint(1, ms); }
        static byte[] txnCommitRequest(long txnId) { return fieldVarint(1, txnId); }
        static byte[] txnAbortRequest(long txnId) { return fieldVarint(1, txnId); }

        static byte[] setRequest(String key, byte[] value, long ttl, boolean nx) {
            byte[] buf = concat(fieldString(1, key), fieldBytes(2, value));
            if (ttl > 0) buf = concat(buf, fieldVarint(3, ttl));
            if (nx) buf = concat(buf, fieldVarint(4, 1));
            return buf;
        }

        static byte[] txnGetRequest(long txnId, String key) {
            return concat(fieldVarint(1, txnId), fieldString(2, key));
        }

        static byte[] txnSetRequest(long txnId, String key, byte[] value, long ttl) {
            byte[] buf = concat(fieldVarint(1, txnId), fieldString(2, key), fieldBytes(3, value));
            if (ttl > 0) buf = concat(buf, fieldVarint(4, ttl));
            return buf;
        }

        static byte[] txnDeleteRequest(long txnId, String key) {
            return concat(fieldVarint(1, txnId), fieldString(2, key));
        }

        static byte[] concat(byte[]... arrays) {
            int total = 0;
            for (byte[] a : arrays) total += a.length;
            byte[] result = new byte[total];
            int pos = 0;
            for (byte[] a : arrays) {
                System.arraycopy(a, 0, result, pos, a.length);
                pos += a.length;
            }
            return result;
        }
    }

    // ── Minimal protobuf decoding ────────────────────────────────────

    static class ProtoDecode {
        static long decodeVarint(byte[] data, int[] offset) {
            long v = 0;
            int shift = 0;
            while (offset[0] < data.length) {
                byte b = data[offset[0]++];
                v |= (long)(b & 0x7F) << shift;
                if ((b & 0x80) == 0) break;
                shift += 7;
            }
            return v;
        }

        static boolean boolField1(byte[] data) {
            if (data == null) return false;
            int[] off = {0};
            while (off[0] < data.length) {
                long tag = decodeVarint(data, off);
                int fnum = (int)(tag >> 3);
                int wtype = (int)(tag & 7);
                if (wtype == 0) {
                    long v = decodeVarint(data, off);
                    if (fnum == 1) return v != 0;
                } else if (wtype == 2) {
                    long len = decodeVarint(data, off);
                    off[0] += (int) len;
                }
            }
            return false;
        }

        static long varintField1(byte[] data) {
            if (data == null) return 0;
            int[] off = {0};
            while (off[0] < data.length) {
                long tag = decodeVarint(data, off);
                int fnum = (int)(tag >> 3);
                int wtype = (int)(tag & 7);
                if (wtype == 0) {
                    long v = decodeVarint(data, off);
                    if (fnum == 1) return v;
                } else if (wtype == 2) {
                    long len = decodeVarint(data, off);
                    off[0] += (int) len;
                }
            }
            return 0;
        }

        static byte[] getResponseValue(byte[] data) {
            if (data == null) return null;
            boolean found = false;
            byte[] value = null;
            int[] off = {0};
            while (off[0] < data.length) {
                long tag = decodeVarint(data, off);
                int fnum = (int)(tag >> 3);
                int wtype = (int)(tag & 7);
                if (wtype == 0) {
                    long v = decodeVarint(data, off);
                    if (fnum == 1) found = (v != 0);
                } else if (wtype == 2) {
                    long len = decodeVarint(data, off);
                    if (fnum == 2) {
                        value = new byte[(int)len];
                        System.arraycopy(data, off[0], value, 0, (int)len);
                    }
                    off[0] += (int) len;
                }
            }
            return found ? value : null;
        }
    }
}
