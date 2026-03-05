"use strict";
// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
Object.defineProperty(exports, "__esModule", { value: true });
exports.ResponseCode = exports.CommandCode = exports.FrameFlags = exports.HEADER_SIZE = exports.VERSION = exports.MAGIC = void 0;
exports.encodeFrame = encodeFrame;
exports.readExact = readExact;
exports.readFrame = readFrame;
/**
 * CleisBin frame codec — 20-byte header wire format.
 */
const errors_1 = require("./errors");
exports.MAGIC = 0xc1e1;
exports.VERSION = 0x01;
exports.HEADER_SIZE = 20;
var FrameFlags;
(function (FrameFlags) {
    FrameFlags[FrameFlags["None"] = 0] = "None";
    FrameFlags[FrameFlags["Stream"] = 1] = "Stream";
    FrameFlags[FrameFlags["Compress"] = 2] = "Compress";
    FrameFlags[FrameFlags["Txn"] = 4] = "Txn";
    FrameFlags[FrameFlags["Last"] = 8] = "Last";
    /** Request synchronous replication ack before server responds. */
    FrameFlags[FrameFlags["SyncAck"] = 16] = "SyncAck";
})(FrameFlags || (exports.FrameFlags = FrameFlags = {}));
var CommandCode;
(function (CommandCode) {
    CommandCode[CommandCode["Get"] = 1] = "Get";
    CommandCode[CommandCode["Set"] = 2] = "Set";
    CommandCode[CommandCode["Delete"] = 3] = "Delete";
    CommandCode[CommandCode["Exists"] = 4] = "Exists";
    CommandCode[CommandCode["MGet"] = 16] = "MGet";
    CommandCode[CommandCode["MSet"] = 17] = "MSet";
    CommandCode[CommandCode["TxnBegin"] = 32] = "TxnBegin";
    CommandCode[CommandCode["TxnCommit"] = 33] = "TxnCommit";
    CommandCode[CommandCode["TxnAbort"] = 34] = "TxnAbort";
    CommandCode[CommandCode["TxnGet"] = 35] = "TxnGet";
    CommandCode[CommandCode["TxnSet"] = 36] = "TxnSet";
    CommandCode[CommandCode["TxnDelete"] = 37] = "TxnDelete";
    CommandCode[CommandCode["TxnExec"] = 38] = "TxnExec";
    CommandCode[CommandCode["Query"] = 48] = "Query";
    CommandCode[CommandCode["Subscribe"] = 49] = "Subscribe";
    CommandCode[CommandCode["Unsubscribe"] = 50] = "Unsubscribe";
    CommandCode[CommandCode["Ping"] = 240] = "Ping";
    CommandCode[CommandCode["Info"] = 241] = "Info";
    CommandCode[CommandCode["Auth"] = 242] = "Auth";
    CommandCode[CommandCode["ClusterInfo"] = 243] = "ClusterInfo";
})(CommandCode || (exports.CommandCode = CommandCode = {}));
var ResponseCode;
(function (ResponseCode) {
    ResponseCode[ResponseCode["Ok"] = 0] = "Ok";
    ResponseCode[ResponseCode["NotFound"] = 1] = "NotFound";
    ResponseCode[ResponseCode["TxnConflict"] = 2] = "TxnConflict";
    ResponseCode[ResponseCode["Expired"] = 3] = "Expired";
    ResponseCode[ResponseCode["AlreadyExists"] = 4] = "AlreadyExists";
    ResponseCode[ResponseCode["AuthRequired"] = 16] = "AuthRequired";
    ResponseCode[ResponseCode["AuthFailed"] = 17] = "AuthFailed";
    ResponseCode[ResponseCode["PermDenied"] = 18] = "PermDenied";
    ResponseCode[ResponseCode["BadRequest"] = 32] = "BadRequest";
    ResponseCode[ResponseCode["SyntaxError"] = 33] = "SyntaxError";
    ResponseCode[ResponseCode["ServerBusy"] = 254] = "ServerBusy";
    ResponseCode[ResponseCode["InternalError"] = 255] = "InternalError";
})(ResponseCode || (exports.ResponseCode = ResponseCode = {}));
/** Serialize a frame to a Buffer. */
function encodeFrame(f) {
    let flags = f.flags;
    let bodyParts = [];
    if (f.txnId != null) {
        flags |= FrameFlags.Txn;
        const txnBuf = Buffer.alloc(8);
        txnBuf.writeBigUInt64LE(f.txnId);
        bodyParts.push(txnBuf);
    }
    bodyParts.push(f.payload);
    const body = Buffer.concat(bodyParts);
    const hdr = Buffer.alloc(exports.HEADER_SIZE);
    hdr.writeUInt16LE(exports.MAGIC, 0);
    hdr[2] = exports.VERSION;
    hdr[3] = flags;
    hdr.writeBigUInt64LE(f.correlationId, 4);
    hdr.writeUInt16LE(f.code, 12);
    // hdr[14..15] reserved
    hdr.writeUInt32LE(body.length, 16);
    return Buffer.concat([hdr, body]);
}
/** Read exactly n bytes from a socket using paused-mode reading. */
async function readExact(socket, n) {
    return new Promise((resolve, reject) => {
        const chunks = [];
        let received = 0;
        function tryRead() {
            while (received < n) {
                const remaining = n - received;
                const chunk = socket.read(remaining);
                if (chunk === null)
                    return; // No data available yet, wait for 'readable'
                chunks.push(chunk);
                received += chunk.length;
            }
            // We have all the data we need
            cleanup();
            resolve(Buffer.concat(chunks).subarray(0, n));
        }
        const onReadable = () => tryRead();
        const onError = (err) => {
            cleanup();
            reject(err);
        };
        const onClose = () => {
            cleanup();
            reject(new errors_1.ProtocolError('Connection closed while reading'));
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
async function readFrame(socket) {
    const hdr = await readExact(socket, exports.HEADER_SIZE);
    const magic = hdr.readUInt16LE(0);
    if (magic !== exports.MAGIC)
        throw new errors_1.ProtocolError(`Bad magic: 0x${magic.toString(16)}`);
    const version = hdr[2];
    if (version !== exports.VERSION)
        throw new errors_1.ProtocolError(`Unsupported version: ${version}`);
    const flags = hdr[3];
    const corrId = hdr.readBigUInt64LE(4);
    const code = hdr.readUInt16LE(12);
    const payloadLen = hdr.readUInt32LE(16);
    const raw = payloadLen > 0 ? await readExact(socket, payloadLen) : Buffer.alloc(0);
    let txnId;
    let payload = raw;
    if ((flags & FrameFlags.Txn) && raw.length >= 8) {
        txnId = raw.readBigUInt64LE(0);
        payload = raw.subarray(8);
    }
    return { correlationId: corrId, flags, code, txnId, payload };
}
