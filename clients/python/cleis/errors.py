# Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.

"""Error types for the Cleis client."""


class CleisError(Exception):
    """Base exception for all Cleis client errors."""
    pass


class ProtocolError(CleisError):
    """Raised on wire protocol violations (bad magic, version mismatch)."""
    pass


class ServerError(CleisError):
    """Raised when the server returns a non-OK response code."""

    CODE_NAMES = {
        0x0001: "NotFound",
        0x0002: "TxnConflict",
        0x0003: "Expired",
        0x0004: "AlreadyExists",
        0x0010: "AuthRequired",
        0x0011: "AuthFailed",
        0x0012: "PermissionDenied",
        0x0020: "BadRequest",
        0x0021: "SyntaxError",
        0x00FE: "ServerBusy",
        0x00FF: "InternalError",
    }

    def __init__(self, code: int, detail: str = ""):
        self.code = code
        name = self.CODE_NAMES.get(code, f"Unknown(0x{code:04X})")
        msg = f"{name}: {detail}" if detail else name
        super().__init__(msg)
