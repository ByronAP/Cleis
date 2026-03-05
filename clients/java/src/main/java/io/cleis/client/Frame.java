// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
package io.cleis.client;

import java.io.*;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * CleisBin frame codec — 20-byte header wire format.
 */
public final class Frame {
    public static final int MAGIC = 0xC1E1;
    public static final int VERSION = 0x01;
    public static final int HEADER_SIZE = 20;

    // Flags
    public static final int FLAG_STREAM   = 0x01;
    public static final int FLAG_COMPRESS = 0x02;
    public static final int FLAG_TXN      = 0x04;
    public static final int FLAG_LAST     = 0x08;
    /** Request synchronous replication ack before server responds. */
    public static final int FLAG_SYNC_ACK = 0x10;

    // Command codes
    public static final int CMD_GET         = 0x0001;
    public static final int CMD_SET         = 0x0002;
    public static final int CMD_DELETE      = 0x0003;
    public static final int CMD_EXISTS      = 0x0004;
    public static final int CMD_MGET        = 0x0010;
    public static final int CMD_MSET        = 0x0011;
    public static final int CMD_TXN_BEGIN   = 0x0020;
    public static final int CMD_TXN_COMMIT  = 0x0021;
    public static final int CMD_TXN_ABORT   = 0x0022;
    public static final int CMD_TXN_GET     = 0x0023;
    public static final int CMD_TXN_SET     = 0x0024;
    public static final int CMD_TXN_DELETE  = 0x0025;
    public static final int CMD_TXN_EXEC    = 0x0026;
    public static final int CMD_QUERY       = 0x0030;
    public static final int CMD_SUBSCRIBE   = 0x0031;
    public static final int CMD_UNSUBSCRIBE = 0x0032;
    public static final int CMD_PING        = 0x00F0;
    public static final int CMD_INFO        = 0x00F1;
    public static final int CMD_AUTH        = 0x00F2;
    public static final int CMD_CLUSTER_INFO = 0x00F3;

    // Response codes
    public static final int RESP_OK              = 0x0000;
    public static final int RESP_NOT_FOUND       = 0x0001;
    public static final int RESP_TXN_CONFLICT    = 0x0002;
    public static final int RESP_EXPIRED         = 0x0003;
    public static final int RESP_ALREADY_EXISTS  = 0x0004;
    public static final int RESP_AUTH_REQUIRED   = 0x0010;
    public static final int RESP_AUTH_FAILED     = 0x0011;
    public static final int RESP_PERM_DENIED     = 0x0012;
    public static final int RESP_BAD_REQUEST     = 0x0020;
    public static final int RESP_SYNTAX_ERROR    = 0x0021;
    public static final int RESP_SERVER_BUSY     = 0x00FE;
    public static final int RESP_INTERNAL_ERROR  = 0x00FF;

    public long correlationId;
    public int flags;
    public int code;
    public Long txnId; // null if not in a transaction
    public byte[] payload;

    public Frame(long correlationId, int flags, int code, Long txnId, byte[] payload) {
        this.correlationId = correlationId;
        this.flags = flags;
        this.code = code;
        this.txnId = txnId;
        this.payload = payload;
    }

    /** Serialize to wire format. */
    public byte[] encode() {
        int f = flags;
        byte[] body;

        if (txnId != null) {
            f |= FLAG_TXN;
            byte[] txnBytes = new byte[8];
            ByteBuffer.wrap(txnBytes).order(ByteOrder.LITTLE_ENDIAN).putLong(txnId);
            body = new byte[8 + payload.length];
            System.arraycopy(txnBytes, 0, body, 0, 8);
            System.arraycopy(payload, 0, body, 8, payload.length);
        } else {
            body = payload;
        }

        byte[] hdr = new byte[HEADER_SIZE];
        ByteBuffer buf = ByteBuffer.wrap(hdr).order(ByteOrder.LITTLE_ENDIAN);
        buf.putShort((short) MAGIC);
        buf.put((byte) VERSION);
        buf.put((byte) f);
        buf.putLong(correlationId);
        buf.putShort((short) code);
        buf.putShort((short) 0); // reserved
        buf.putInt(body.length);

        byte[] result = new byte[HEADER_SIZE + body.length];
        System.arraycopy(hdr, 0, result, 0, HEADER_SIZE);
        System.arraycopy(body, 0, result, HEADER_SIZE, body.length);
        return result;
    }

    /** Read a frame from the input stream. */
    public static Frame decode(DataInputStream in) throws IOException {
        byte[] hdr = new byte[HEADER_SIZE];
        in.readFully(hdr);

        ByteBuffer buf = ByteBuffer.wrap(hdr).order(ByteOrder.LITTLE_ENDIAN);
        int magic = buf.getShort() & 0xFFFF;
        if (magic != MAGIC) {
            throw new IOException("Bad magic: 0x" + Integer.toHexString(magic));
        }
        int version = buf.get() & 0xFF;
        if (version != VERSION) {
            throw new IOException("Unsupported version: " + version);
        }
        int flags = buf.get() & 0xFF;
        long corrId = buf.getLong();
        int code = buf.getShort() & 0xFFFF;
        buf.getShort(); // reserved
        int payloadLen = buf.getInt();

        byte[] raw = new byte[payloadLen];
        if (payloadLen > 0) {
            in.readFully(raw);
        }

        Long txnId = null;
        byte[] payload = raw;
        if ((flags & FLAG_TXN) != 0 && raw.length >= 8) {
            txnId = ByteBuffer.wrap(raw, 0, 8).order(ByteOrder.LITTLE_ENDIAN).getLong();
            payload = new byte[raw.length - 8];
            System.arraycopy(raw, 8, payload, 0, payload.length);
        }

        return new Frame(corrId, flags, code, txnId, payload);
    }
}
