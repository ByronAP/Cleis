// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.

/** Base class for all Cleis client errors. */
export class CleisError extends Error {
    constructor(message: string) {
        super(message);
        this.name = 'CleisError';
    }
}

/** Raised on wire protocol violations. */
export class ProtocolError extends CleisError {
    constructor(message: string) {
        super(message);
        this.name = 'ProtocolError';
    }
}

/** Raised when the server returns a non-OK response code. */
export class ServerError extends CleisError {
    static readonly CODE_NAMES: Record<number, string> = {
        0x0001: 'NotFound',
        0x0002: 'TxnConflict',
        0x0003: 'Expired',
        0x0004: 'AlreadyExists',
        0x0010: 'AuthRequired',
        0x0011: 'AuthFailed',
        0x0012: 'PermissionDenied',
        0x0020: 'BadRequest',
        0x0021: 'SyntaxError',
        0x00fe: 'ServerBusy',
        0x00ff: 'InternalError',
    };

    readonly code: number;

    constructor(code: number) {
        const name = ServerError.CODE_NAMES[code] ?? `Unknown(0x${code.toString(16).padStart(4, '0')})`;
        super(`Server error: ${name}`);
        this.name = 'ServerError';
        this.code = code;
    }
}
