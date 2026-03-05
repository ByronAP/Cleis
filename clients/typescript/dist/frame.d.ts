export declare const MAGIC = 49633;
export declare const VERSION = 1;
export declare const HEADER_SIZE = 20;
export declare enum FrameFlags {
    None = 0,
    Stream = 1,
    Compress = 2,
    Txn = 4,
    Last = 8,
    /** Request synchronous replication ack before server responds. */
    SyncAck = 16
}
export declare enum CommandCode {
    Get = 1,
    Set = 2,
    Delete = 3,
    Exists = 4,
    MGet = 16,
    MSet = 17,
    TxnBegin = 32,
    TxnCommit = 33,
    TxnAbort = 34,
    TxnGet = 35,
    TxnSet = 36,
    TxnDelete = 37,
    TxnExec = 38,
    Query = 48,
    Subscribe = 49,
    Unsubscribe = 50,
    Ping = 240,
    Info = 241,
    Auth = 242,
    ClusterInfo = 243
}
export declare enum ResponseCode {
    Ok = 0,
    NotFound = 1,
    TxnConflict = 2,
    Expired = 3,
    AlreadyExists = 4,
    AuthRequired = 16,
    AuthFailed = 17,
    PermDenied = 18,
    BadRequest = 32,
    SyntaxError = 33,
    ServerBusy = 254,
    InternalError = 255
}
export interface Frame {
    correlationId: bigint;
    flags: FrameFlags;
    code: number;
    txnId?: bigint;
    payload: Buffer;
}
/** Serialize a frame to a Buffer. */
export declare function encodeFrame(f: Frame): Buffer;
/** Read exactly n bytes from a socket using paused-mode reading. */
export declare function readExact(socket: import('net').Socket, n: number): Promise<Buffer>;
/** Read a frame from a socket. */
export declare function readFrame(socket: import('net').Socket): Promise<Frame>;
