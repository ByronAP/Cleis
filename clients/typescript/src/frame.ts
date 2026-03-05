// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.

/**
 * CleisBin frame codec — 20-byte header wire format.
 */

import { ProtocolError } from './errors';

export const MAGIC = 0xc1e1;
export const VERSION = 0x01;
export const HEADER_SIZE = 20;

export enum FrameFlags {
    None = 0x00,
    Stream = 0x01,
    Compress = 0x02,
    Txn = 0x04,
    Last = 0x08,
    /** Request synchronous replication ack before server responds. */
    SyncAck = 0x10,
}

export enum CommandCode {
    Get = 0x0001,
    Set = 0x0002,
    Delete = 0x0003,
    Exists = 0x0004,
    MGet = 0x0010,
    MSet = 0x0011,
    TxnBegin = 0x0020,
    TxnCommit = 0x0021,
    TxnAbort = 0x0022,
    TxnGet = 0x0023,
    TxnSet = 0x0024,
    TxnDelete = 0x0025,
    TxnExec = 0x0026,
    Query = 0x0030,
    Subscribe = 0x0031,
    Unsubscribe = 0x0032,
    Ping = 0x00f0,
    Info = 0x00f1,
    Auth = 0x00f2,
    ClusterInfo = 0x00f3,
}

export enum ResponseCode {
    Ok = 0x0000,
    NotFound = 0x0001,
    TxnConflict = 0x0002,
    Expired = 0x0003,
    AlreadyExists = 0x0004,
    AuthRequired = 0x0010,
    AuthFailed = 0x0011,
    PermDenied = 0x0012,
    BadRequest = 0x0020,
    SyntaxError = 0x0021,
    ServerBusy = 0x00fe,
    InternalError = 0x00ff,
}

export interface Frame {
    correlationId: bigint;
    flags: FrameFlags;
    code: number;
    txnId?: bigint;
    payload: Buffer;
}

/** Serialize a frame to a Buffer. */
export function encodeFrame(f: Frame): Buffer {
    let flags = f.flags;
    let bodyParts: Buffer[] = [];

    if (f.txnId != null) {
        flags |= FrameFlags.Txn;
        const txnBuf = Buffer.alloc(8);
        txnBuf.writeBigUInt64LE(f.txnId);
        bodyParts.push(txnBuf);
    }

    bodyParts.push(f.payload);
    const body = Buffer.concat(bodyParts);

    const hdr = Buffer.alloc(HEADER_SIZE);
    hdr.writeUInt16LE(MAGIC, 0);
    hdr[2] = VERSION;
    hdr[3] = flags;
    hdr.writeBigUInt64LE(f.correlationId, 4);
    hdr.writeUInt16LE(f.code, 12);
    // hdr[14..15] reserved
    hdr.writeUInt32LE(body.length, 16);

    return Buffer.concat([hdr, body]);
}

/** Read exactly n bytes from a socket using paused-mode reading. */
export async function readExact(socket: import('net').Socket, n: number): Promise<Buffer> {
    return new Promise<Buffer>((resolve, reject) => {
        const chunks: Buffer[] = [];
        let received = 0;

        function tryRead() {
            while (received < n) {
                const remaining = n - received;
                const chunk = socket.read(remaining) as Buffer | null;
                if (chunk === null) return; // No data available yet, wait for 'readable'
                chunks.push(chunk);
                received += chunk.length;
            }
            // We have all the data we need
            cleanup();
            resolve(Buffer.concat(chunks).subarray(0, n));
        }

        const onReadable = () => tryRead();

        const onError = (err: Error) => {
            cleanup();
            reject(err);
        };

        const onClose = () => {
            cleanup();
            reject(new ProtocolError('Connection closed while reading'));
        };

        function cleanup() {
            socket.removeListener('readable', onReadable);
            socket.removeListener('error', onError);
            socket.removeListener('close', onClose);
        }

        socket.on('readable', onReadable);
        socket.on('error', onError);
        socket.on('close', onClose);

        // Try reading immediately in case data is already buffered
        tryRead();
    });
}

/** Read a frame from a socket. */
export async function readFrame(socket: import('net').Socket): Promise<Frame> {
    const hdr = await readExact(socket, HEADER_SIZE);

    const magic = hdr.readUInt16LE(0);
    if (magic !== MAGIC) throw new ProtocolError(`Bad magic: 0x${magic.toString(16)}`);

    const version = hdr[2];
    if (version !== VERSION) throw new ProtocolError(`Unsupported version: ${version}`);

    const flags = hdr[3] as FrameFlags;
    const corrId = hdr.readBigUInt64LE(4);
    const code = hdr.readUInt16LE(12);
    const payloadLen = hdr.readUInt32LE(16);

    const raw = payloadLen > 0 ? await readExact(socket, payloadLen) : Buffer.alloc(0);

    let txnId: bigint | undefined;
    let payload = raw;
    if ((flags & FrameFlags.Txn) && raw.length >= 8) {
        txnId = raw.readBigUInt64LE(0);
        payload = raw.subarray(8);
    }

    return { correlationId: corrId, flags, code, txnId, payload };
}
