"use strict";
// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
Object.defineProperty(exports, "__esModule", { value: true });
exports.ServerError = exports.ProtocolError = exports.CleisError = void 0;
/** Base class for all Cleis client errors. */
class CleisError extends Error {
    constructor(message) {
        super(message);
        this.name = 'CleisError';
    }
}
exports.CleisError = CleisError;
/** Raised on wire protocol violations. */
class ProtocolError extends CleisError {
    constructor(message) {
        super(message);
        this.name = 'ProtocolError';
    }
}
exports.ProtocolError = ProtocolError;
/** Raised when the server returns a non-OK response code. */
class ServerError extends CleisError {
    static CODE_NAMES = {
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
    code;
    constructor(code) {
        const name = ServerError.CODE_NAMES[code] ?? `Unknown(0x${code.toString(16).padStart(4, '0')})`;
        super(`Server error: ${name}`);
        this.name = 'ServerError';
        this.code = code;
    }
}
exports.ServerError = ServerError;
