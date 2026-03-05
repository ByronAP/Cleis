# Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.

"""CleisBin frame codec — 20-byte header wire format."""

import struct
from dataclasses import dataclass
from enum import IntEnum, IntFlag
from typing import Optional


MAGIC = 0xC1E1
VERSION = 0x01
HEADER_SIZE = 20
HEADER_FMT = "<HBBQHHI"  # magic(2) version(1) flags(1) corr_id(8) code(2) reserved(2) payload_len(4)


class FrameFlags(IntFlag):
    NONE     = 0x00
    STREAM   = 0x01
    COMPRESS = 0x02
    TXN      = 0x04
    LAST     = 0x08
    SYNC_ACK = 0x10  # Request synchronous replication ack


class CommandCode(IntEnum):
    GET          = 0x0001
    SET          = 0x0002
    DELETE       = 0x0003
    EXISTS       = 0x0004
    MGET         = 0x0010
    MSET         = 0x0011
    TXN_BEGIN    = 0x0020
    TXN_COMMIT   = 0x0021
    TXN_ABORT    = 0x0022
    TXN_GET      = 0x0023
    TXN_SET      = 0x0024
    TXN_DELETE   = 0x0025
    TXN_EXEC     = 0x0026
    QUERY        = 0x0030
    SUBSCRIBE    = 0x0031
    UNSUBSCRIBE  = 0x0032
    PING         = 0x00F0
    INFO         = 0x00F1
    AUTH         = 0x00F2
    CLUSTER_INFO = 0x00F3


class ResponseCode(IntEnum):
    OK               = 0x0000
    NOT_FOUND        = 0x0001
    TXN_CONFLICT     = 0x0002
    EXPIRED          = 0x0003
    ALREADY_EXISTS   = 0x0004
    AUTH_REQUIRED    = 0x0010
    AUTH_FAILED      = 0x0011
    PERMISSION_DENIED = 0x0012
    BAD_REQUEST      = 0x0020
    SYNTAX_ERROR     = 0x0021
    SERVER_BUSY      = 0x00FE
    INTERNAL_ERROR   = 0x00FF


@dataclass
class Frame:
    correlation_id: int
    flags: FrameFlags
    code: int
    txn_id: Optional[int]
    payload: bytes

    def to_bytes(self) -> bytes:
        """Serialize this frame to wire format."""
        flags = self.flags
        body = b""

        if self.txn_id is not None:
            flags |= FrameFlags.TXN
            body = struct.pack("<Q", self.txn_id)

        body += self.payload
        hdr = struct.pack(
            HEADER_FMT,
            MAGIC, VERSION, int(flags),
            self.correlation_id, self.code, 0,
            len(body),
        )
        return hdr + body

    @classmethod
    def from_stream(cls, reader) -> "Frame":
        """Read a frame from a file-like object (socket.makefile / BufferedReader)."""
        hdr = _read_exact(reader, HEADER_SIZE)
        magic, version, flags_byte, corr_id, code, _reserved, payload_len = struct.unpack(HEADER_FMT, hdr)

        if magic != MAGIC:
            from cleis.errors import ProtocolError
            raise ProtocolError(f"Bad magic: 0x{magic:04X}")
        if version != VERSION:
            from cleis.errors import ProtocolError
            raise ProtocolError(f"Unsupported version: {version}")

        flags = FrameFlags(flags_byte)
        raw = _read_exact(reader, payload_len) if payload_len > 0 else b""

        txn_id = None
        payload = raw
        if flags & FrameFlags.TXN and len(raw) >= 8:
            txn_id = struct.unpack("<Q", raw[:8])[0]
            payload = raw[8:]

        return cls(
            correlation_id=corr_id,
            flags=flags,
            code=code,
            txn_id=txn_id,
            payload=payload,
        )


def _read_exact(reader, n: int) -> bytes:
    """Read exactly n bytes from a stream."""
    data = b""
    while len(data) < n:
        chunk = reader.read(n - len(data))
        if not chunk:
            from cleis.errors import ProtocolError
            raise ProtocolError("Unexpected end of stream")
        data += chunk
    return data
