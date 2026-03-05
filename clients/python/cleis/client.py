# Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.

"""Main Cleis client — full KV, transaction, query, and admin operations."""

import socket
import ssl
import threading
from dataclasses import dataclass
from enum import Enum
from typing import Dict, List, Optional, Tuple

import msgpack

from cleis.errors import ServerError
from cleis.frame import CommandCode, Frame, FrameFlags, ResponseCode


class Transport(Enum):
    """Wire protocol transport selection."""
    CLEISBIN = "CleisBin"
    GRPC = "gRPC"
    QUIC = "QUIC"


@dataclass
class GetResponse:
    """Result of a GET operation."""
    found: bool
    value: Optional[bytes] = None
    version_ts: int = 0


@dataclass
class QueryRow:
    """A single row from a CQL query result."""
    key: str
    value: bytes


@dataclass
class QueryResponse:
    """Result of a QUERY operation."""
    rows: List[QueryRow]
    total_count: int


@dataclass
class TxnExecOp:
    """An operation within a TXN_EXEC batch."""
    op: str
    key: str
    value: Optional[bytes] = None
    ttl_seconds: Optional[int] = None


@dataclass
class TxnExecOpResult:
    """A per-operation result from a TXN_EXEC batch."""
    index: int
    ok: bool
    error: Optional[str] = None


@dataclass
class TxnExecResponse:
    """Response from a TXN_EXEC batch."""
    commit_ts: int
    ok: bool
    results: List[TxnExecOpResult]


class Transaction:
    """An active MVCC transaction."""

    def __init__(self, txn_id: int, client: "CleisClient"):
        self._txn_id = txn_id
        self._client = client
        self._completed = False

    @property
    def txn_id(self) -> int:
        return self._txn_id

    def get(self, key: str) -> GetResponse:
        payload = msgpack.packb({"key": key})
        resp = self._client._request(CommandCode.TXN_GET, payload, self._txn_id)
        if resp.code == ResponseCode.NOT_FOUND:
            return GetResponse(found=False)
        _check(resp)
        # Server sends raw value bytes directly as payload (no msgpack wrapping)
        return GetResponse(found=True, value=bytes(resp.payload))

    def set(self, key: str, value: bytes, ttl_seconds: int = 0) -> bool:
        payload = msgpack.packb({"key": key, "value": value, "ttl_seconds": ttl_seconds})
        resp = self._client._request(CommandCode.TXN_SET, payload, self._txn_id)
        _check(resp)
        return msgpack.unpackb(resp.payload, raw=False).get("ok", True)

    def delete(self, key: str) -> bool:
        payload = msgpack.packb({"key": key})
        resp = self._client._request(CommandCode.TXN_DELETE, payload, self._txn_id)
        _check(resp)
        return msgpack.unpackb(resp.payload, raw=False).get("deleted", False)

    def commit(self) -> int:
        payload = msgpack.packb({})
        resp = self._client._request(CommandCode.TXN_COMMIT, payload, self._txn_id)
        _check(resp)
        self._completed = True
        return msgpack.unpackb(resp.payload, raw=False).get("commit_ts", 0)

    def abort(self) -> None:
        payload = msgpack.packb({})
        self._client._request(CommandCode.TXN_ABORT, payload, self._txn_id)
        self._completed = True

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if not self._completed:
            try:
                self.abort()
            except Exception:
                pass
        return False


class CleisClient:
    """Cleis client supporting CleisBin, gRPC, and QUIC transports.

    Usage::

        client = CleisClient("127.0.0.1", 6380)
        client.set("user:1", b"alice")
        result = client.get("user:1")
        client.close()
    """

    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 6380,
        transport: Transport = Transport.CLEISBIN,
        timeout: float = 30.0,
        use_tls: bool = True,
        verify_cert: bool = False,
    ):
        self._host = host
        self._port = port
        self._transport = transport
        self._timeout = timeout
        self._use_tls = use_tls
        self._verify_cert = verify_cert
        self._lock = threading.Lock()
        self._next_id = 0
        self._sock: Optional[socket.socket] = None
        self._reader = None

    def connect(self) -> None:
        """Establish the TCP connection (with optional TLS)."""
        if self._sock is not None:
            return
        raw_sock = socket.create_connection((self._host, self._port), timeout=self._timeout)
        raw_sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)

        if self._use_tls:
            ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            if not self._verify_cert:
                ctx.check_hostname = False
                ctx.verify_mode = ssl.CERT_NONE
            self._sock = ctx.wrap_socket(raw_sock, server_hostname=self._host)
        else:
            self._sock = raw_sock

        self._reader = self._sock.makefile("rb")

    def close(self) -> None:
        """Close the connection."""
        if self._reader:
            self._reader.close()
        if self._sock:
            self._sock.close()
        self._sock = None

    def __enter__(self):
        self.connect()
        return self

    def __exit__(self, *args):
        self.close()

    def _next_corr_id(self) -> int:
        self._next_id += 1
        return self._next_id

    def _request(self, cmd: CommandCode, payload: bytes, txn_id: Optional[int] = None, extra_flags: FrameFlags = FrameFlags.NONE) -> Frame:
        if self._sock is None:
            self.connect()

        frame = Frame(
            correlation_id=self._next_corr_id(),
            flags=extra_flags,
            code=cmd,
            txn_id=txn_id,
            payload=payload,
        )

        with self._lock:
            self._sock.sendall(frame.to_bytes())
            return Frame.from_stream(self._reader)

    # ── KV Operations ────────────────────────────────────────────────

    def get(self, key: str) -> GetResponse:
        payload = msgpack.packb({"key": key})
        resp = self._request(CommandCode.GET, payload)
        if resp.code == ResponseCode.NOT_FOUND:
            return GetResponse(found=False)
        _check(resp)
        # Server sends raw value bytes directly as payload (no msgpack wrapping)
        return GetResponse(found=True, value=bytes(resp.payload))

    def set(self, key: str, value: bytes, ttl_seconds: int = None, if_not_exists: bool = False, sync_ack: bool = False) -> bool:
        req = {"key": key, "value": value}
        if ttl_seconds is not None and ttl_seconds > 0:
            req["ttl_seconds"] = ttl_seconds
        if if_not_exists:
            req["if_not_exists"] = True
        payload = msgpack.packb(req)
        flags = FrameFlags.SYNC_ACK if sync_ack else FrameFlags.NONE
        resp = self._request(CommandCode.SET, payload, extra_flags=flags)
        if resp.code == ResponseCode.ALREADY_EXISTS:
            return False
        _check(resp)
        data = msgpack.unpackb(resp.payload, raw=False)
        if isinstance(data, dict):
            return data.get("ok", True)
        return True  # Server returned non-dict (e.g. list or scalar) — treat as success

    def delete(self, key: str, sync_ack: bool = False) -> bool:
        payload = msgpack.packb({"key": key})
        flags = FrameFlags.SYNC_ACK if sync_ack else FrameFlags.NONE
        resp = self._request(CommandCode.DELETE, payload, extra_flags=flags)
        _check(resp)
        data = msgpack.unpackb(resp.payload, raw=False)
        if isinstance(data, dict):
            return data.get("deleted", False)
        return bool(data)

    def exists(self, key: str) -> bool:
        payload = msgpack.packb({"key": key})
        resp = self._request(CommandCode.EXISTS, payload)
        _check(resp)
        data = msgpack.unpackb(resp.payload, raw=False)
        if isinstance(data, dict):
            return data.get("exists", False)
        return bool(data)

    def mget(self, keys: List[str]) -> List[GetResponse]:
        payload = msgpack.packb({"keys": keys})
        resp = self._request(CommandCode.MGET, payload)
        _check(resp)
        data = msgpack.unpackb(resp.payload, raw=False)
        results = []
        for v in data.get("values", []):
            if v is None or (isinstance(v, dict) and not v.get("found", False)):
                results.append(GetResponse(found=False))
            elif isinstance(v, dict):
                results.append(GetResponse(found=True, value=v.get("value"), version_ts=v.get("version_ts", 0)))
            else:
                results.append(GetResponse(found=False))
        return results

    def mset(self, entries: Dict[str, bytes]) -> bool:
        entry_list = [{"key": k, "value": v, "ttl_seconds": 0} for k, v in entries.items()]
        payload = msgpack.packb({"entries": entry_list})
        resp = self._request(CommandCode.MSET, payload)
        _check(resp)
        return msgpack.unpackb(resp.payload, raw=False).get("ok", True)

    # ── Query ────────────────────────────────────────────────────────

    def query(self, cql: str) -> QueryResponse:
        payload = msgpack.packb({"cql": cql})
        resp = self._request(CommandCode.QUERY, payload)
        _check(resp)
        data = msgpack.unpackb(resp.payload, raw=False)
        rows = [QueryRow(key=r["key"], value=r["value"]) for r in data.get("rows", [])]
        return QueryResponse(rows=rows, total_count=data.get("total_count", 0))

    # ── Transactions ─────────────────────────────────────────────────

    def begin(self, timeout_ms: int = 30000) -> Transaction:
        payload = msgpack.packb({"timeout_ms": timeout_ms})
        resp = self._request(CommandCode.TXN_BEGIN, payload)
        _check(resp)
        data = msgpack.unpackb(resp.payload, raw=False)
        if isinstance(data, dict):
            txn_id = data.get("txn_id", 0)
        elif isinstance(data, (int, float)):
            txn_id = int(data)
        else:
            txn_id = 0
        return Transaction(txn_id=txn_id, client=self)

    def exec(self, ops: List[TxnExecOp], on_error: Optional[str] = None) -> TxnExecResponse:
        """Execute multiple operations as a single transaction in one round-trip."""
        op_dicts = []
        for op in ops:
            d = {"op": op.op, "key": op.key}
            if op.value is not None:
                d["value"] = op.value
            if op.ttl_seconds is not None:
                d["ttl_seconds"] = op.ttl_seconds
            op_dicts.append(d)
        
        req = {"ops": op_dicts}
        if on_error is not None:
            req["on_error"] = on_error
            
        payload = msgpack.packb(req)
        resp = self._request(CommandCode.TXN_EXEC, payload)
        
        _check(resp)
        data = msgpack.unpackb(resp.payload, raw=False)
        
        results = []
        for r in data.get("results", []):
            results.append(TxnExecOpResult(
                index=r.get("index", 0),
                ok=r.get("ok", False),
                error=r.get("error")
            ))
            
        return TxnExecResponse(
            commit_ts=data.get("commit_ts", 0),
            ok=data.get("ok", False),
            results=results
        )

    # ── Admin ────────────────────────────────────────────────────────

    def ping(self) -> str:
        resp = self._request(CommandCode.PING, msgpack.packb({}))
        _check(resp)
        data = msgpack.unpackb(resp.payload, raw=False)
        if isinstance(data, dict):
            return data.get("pong", "")
        return str(data)

    def info(self) -> dict:
        """Return server information (version, uptime, memory, etc.)."""
        resp = self._request(CommandCode.INFO, msgpack.packb({}))
        _check(resp)
        data = msgpack.unpackb(resp.payload, raw=False)
        return data if isinstance(data, dict) else {}

    def auth(self, username: str, password: str) -> bool:
        """Authenticate this connection."""
        payload = msgpack.packb({"username": username, "password": password})
        resp = self._request(CommandCode.AUTH, payload)
        if resp.code == ResponseCode.AUTH_FAILED:
            return False
        _check(resp)
        data = msgpack.unpackb(resp.payload, raw=False)
        return data.get("ok", True) if isinstance(data, dict) else True

    def cluster_info(self) -> dict:
        """Return cluster topology information."""
        resp = self._request(CommandCode.CLUSTER_INFO, msgpack.packb({}))
        _check(resp)
        data = msgpack.unpackb(resp.payload, raw=False)
        return data if isinstance(data, dict) else {}

    def subscribe(self, cql: str) -> QueryResponse:
        """Subscribe to a CQL query. Returns the initial result snapshot."""
        payload = msgpack.packb({"cql": cql})
        resp = self._request(CommandCode.SUBSCRIBE, payload)
        _check(resp)
        data = msgpack.unpackb(resp.payload, raw=False)
        rows = [QueryRow(key=r["key"], value=r["value"]) for r in data.get("rows", [])]
        return QueryResponse(rows=rows, total_count=data.get("total_count", len(rows)))


def _check(resp: Frame) -> None:
    """Raise ServerError if the response code is not OK."""
    if resp.code != ResponseCode.OK:
        raise ServerError(resp.code)

