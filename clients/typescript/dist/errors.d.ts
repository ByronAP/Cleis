/** Base class for all Cleis client errors. */
export declare class CleisError extends Error {
    constructor(message: string);
}
/** Raised on wire protocol violations. */
export declare class ProtocolError extends CleisError {
    constructor(message: string);
}
/** Raised when the server returns a non-OK response code. */
export declare class ServerError extends CleisError {
    static readonly CODE_NAMES: Record<number, string>;
    readonly code: number;
    constructor(code: number);
}
