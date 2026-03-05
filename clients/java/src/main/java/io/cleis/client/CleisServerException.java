// Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.
package io.cleis.client;

/**
 * Thrown when the Cleis server returns a non-OK response code.
 */
public class CleisServerException extends RuntimeException {
    private final int code;

    public CleisServerException(int code) {
        super(nameFor(code));
        this.code = code;
    }

    public int getCode() {
        return code;
    }

    private static String nameFor(int code) {
        switch (code) {
            case Frame.RESP_NOT_FOUND:      return "NotFound";
            case Frame.RESP_TXN_CONFLICT:   return "TxnConflict";
            case Frame.RESP_EXPIRED:        return "Expired";
            case Frame.RESP_ALREADY_EXISTS: return "AlreadyExists";
            case Frame.RESP_AUTH_REQUIRED:  return "AuthRequired";
            case Frame.RESP_AUTH_FAILED:    return "AuthFailed";
            case Frame.RESP_PERM_DENIED:   return "PermissionDenied";
            case Frame.RESP_BAD_REQUEST:   return "BadRequest";
            case Frame.RESP_SYNTAX_ERROR:  return "SyntaxError";
            case Frame.RESP_SERVER_BUSY:   return "ServerBusy";
            case Frame.RESP_INTERNAL_ERROR: return "InternalError";
            default: return String.format("Unknown(0x%04X)", code);
        }
    }
}
