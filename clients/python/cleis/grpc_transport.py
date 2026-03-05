# Copyright (c) 2025 Cleis Contributors. Licensed under the MIT License.

"""gRPC transport for the Cleis Python client.

Requires the optional 'grpc' extra: pip install cleis[grpc]
Uses dynamic proto loading — no pre-generated stubs needed.
"""

import os
from typing import Dict, List, Optional, Tuple

import grpc

from cleis.errors import CleisError, ServerError

# Locate proto files relative to this package
_PROTO_DIR = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", "..", "..", "proto"))


def _load_protos():
    """Dynamically load proto files at runtime."""
    from grpc_tools import protoc

    # Build proto descriptors dynamically
    import grpc_tools._proto  # noqa: sanity check

    # Use grpc.protos_and_services for dynamic loading
    # This requires grpcio-tools to be installed
    from grpc import protos_and_services

    cleis_protos, cleis_services = protos_and_services("cleis.proto")
    admin_protos, admin_services = protos_and_services("admin.proto")
    return cleis_protos, cleis_services, admin_protos, admin_services


class GrpcTransport:
    """gRPC transport implementation for the Cleis client.

    Wraps a gRPC channel and provides typed methods for all Cleis RPCs.

    Usage::

        from cleis.grpc_transport import GrpcTransport

        transport = GrpcTransport("127.0.0.1:6381")
        result = transport.get("user:1")
        transport.close()
    """

    def __init__(self, endpoint: str, use_tls: bool = True, timeout: float = 30.0):
        self._timeout = timeout

        if use_tls:
            credentials = grpc.ssl_channel_credentials()
            self._channel = grpc.secure_channel(endpoint, credentials)
        else:
            self._channel = grpc.insecure_channel(endpoint)

        # Import generated stubs (users must generate them first)
        # For now, use unary-unary generic calls via the channel
        self._channel_ready = True

    def close(self):
        """Close the gRPC channel."""
        if self._channel:
            self._channel.close()

    # ── KV Operations ────────────────────────────────────────────────

    def get(self, key: str) -> Optional[bytes]:
        """Get a value by key. Returns None if not found."""
        method = "/cleis.v1.Cleis/Get"
        request = _encode_get_request(key)
        response = self._unary_call(method, request)
        return _decode_get_response(response)

    def set(self, key: str, value: bytes, ttl_seconds: int = 0,
            if_not_exists: bool = False) -> bool:
        """Set a key-value pair."""
        method = "/cleis.v1.Cleis/Set"
        request = _encode_set_request(key, value, ttl_seconds, if_not_exists)
        response = self._unary_call(method, request)
        return _decode_set_response(response)

    def delete(self, key: str) -> bool:
        """Delete a key."""
        method = "/cleis.v1.Cleis/Delete"
        request = _encode_delete_request(key)
        response = self._unary_call(method, request)
        return _decode_delete_response(response)

    def mget(self, keys: List[str]) -> List[Optional[bytes]]:
        """Get multiple keys."""
        method = "/cleis.v1.Cleis/MGet"
        request = _encode_mget_request(keys)
        response = self._unary_call(method, request)
        return _decode_mget_response(response)

    def mset(self, entries: Dict[str, bytes]) -> bool:
        """Set multiple key-value pairs."""
        method = "/cleis.v1.Cleis/MSet"
        request = _encode_mset_request(entries)
        response = self._unary_call(method, request)
        return _decode_mset_response(response)

    # ── Transaction Operations ───────────────────────────────────────

    def txn_begin(self, timeout_ms: int = 30000) -> int:
        """Begin a transaction, returns txn_id."""
        method = "/cleis.v1.Cleis/TxnBegin"
        request = _encode_txn_begin_request(timeout_ms)
        response = self._unary_call(method, request)
        return _decode_txn_begin_response(response)

    def txn_get(self, txn_id: int, key: str) -> Optional[bytes]:
        method = "/cleis.v1.Cleis/TxnGet"
        request = _encode_txn_get_request(txn_id, key)
        response = self._unary_call(method, request)
        return _decode_txn_get_response(response)

    def txn_set(self, txn_id: int, key: str, value: bytes, ttl_seconds: int = 0) -> bool:
        method = "/cleis.v1.Cleis/TxnSet"
        request = _encode_txn_set_request(txn_id, key, value, ttl_seconds)
        response = self._unary_call(method, request)
        return _decode_txn_set_response(response)

    def txn_delete(self, txn_id: int, key: str) -> bool:
        method = "/cleis.v1.Cleis/TxnDelete"
        request = _encode_txn_delete_request(txn_id, key)
        response = self._unary_call(method, request)
        return _decode_txn_delete_response(response)

    def txn_commit(self, txn_id: int) -> int:
        method = "/cleis.v1.Cleis/TxnCommit"
        request = _encode_txn_commit_request(txn_id)
        response = self._unary_call(method, request)
        return _decode_txn_commit_response(response)

    def txn_abort(self, txn_id: int) -> None:
        method = "/cleis.v1.Cleis/TxnAbort"
        request = _encode_txn_abort_request(txn_id)
        self._unary_call(method, request)

    # ── Query Operations ─────────────────────────────────────────────

    def query(self, cql: str):
        method = "/cleis.v1.Cleis/Query"
        request = _encode_query_request(cql)
        response = self._unary_call(method, request)
        return _decode_query_response(response)

    # ── Internal ─────────────────────────────────────────────────────

    def _unary_call(self, method: str, request: bytes) -> bytes:
        """Make a generic unary-unary gRPC call using raw bytes."""
        try:
            response = self._channel.unary_unary(
                method,
                request_serializer=lambda x: x,
                response_deserializer=lambda x: x,
            )(request, timeout=self._timeout)
            return response
        except grpc.RpcError as e:
            raise CleisError(f"gRPC error: {e.code()}: {e.details()}") from e


# ── Proto encoding (minimal hand-rolled protobuf) ────────────────────
# These functions produce valid protobuf binary without requiring generated stubs.
# Field numbers match cleis.proto exactly.

def _encode_varint(value: int) -> bytes:
    result = bytearray()
    while value > 0x7F:
        result.append((value & 0x7F) | 0x80)
        value >>= 7
    result.append(value & 0x7F)
    return bytes(result)

def _encode_field_string(field_number: int, value: str) -> bytes:
    data = value.encode("utf-8")
    return _encode_varint((field_number << 3) | 2) + _encode_varint(len(data)) + data

def _encode_field_bytes(field_number: int, value: bytes) -> bytes:
    return _encode_varint((field_number << 3) | 2) + _encode_varint(len(value)) + value

def _encode_field_varint(field_number: int, value: int) -> bytes:
    if value == 0:
        return b""
    return _encode_varint((field_number << 3) | 0) + _encode_varint(value)

def _encode_field_bool(field_number: int, value: bool) -> bytes:
    if not value:
        return b""
    return _encode_varint((field_number << 3) | 0) + b'\x01'

def _encode_get_request(key: str) -> bytes:
    return _encode_field_string(1, key)

def _encode_set_request(key: str, value: bytes, ttl: int, if_not_exists: bool) -> bytes:
    result = _encode_field_string(1, key) + _encode_field_bytes(2, value)
    if ttl > 0:
        result += _encode_field_varint(3, ttl)
    if if_not_exists:
        result += _encode_field_bool(4, True)
    return result

def _encode_delete_request(key: str) -> bytes:
    return _encode_field_string(1, key)

def _encode_mget_request(keys: List[str]) -> bytes:
    return b"".join(_encode_field_string(1, k) for k in keys)

def _encode_mset_request(entries: Dict[str, bytes]) -> bytes:
    result = b""
    for k, v in entries.items():
        entry = _encode_field_string(1, k) + _encode_field_bytes(2, v)
        result += _encode_field_bytes(1, entry)  # entries is field 1, repeated message
    return result

def _encode_txn_begin_request(timeout_ms: int) -> bytes:
    return _encode_field_varint(1, timeout_ms)

def _encode_txn_get_request(txn_id: int, key: str) -> bytes:
    return _encode_field_varint(1, txn_id) + _encode_field_string(2, key)

def _encode_txn_set_request(txn_id: int, key: str, value: bytes, ttl: int) -> bytes:
    result = _encode_field_varint(1, txn_id) + _encode_field_string(2, key) + _encode_field_bytes(3, value)
    if ttl > 0:
        result += _encode_field_varint(4, ttl)
    return result

def _encode_txn_delete_request(txn_id: int, key: str) -> bytes:
    return _encode_field_varint(1, txn_id) + _encode_field_string(2, key)

def _encode_txn_commit_request(txn_id: int) -> bytes:
    return _encode_field_varint(1, txn_id)

def _encode_txn_abort_request(txn_id: int) -> bytes:
    return _encode_field_varint(1, txn_id)

def _encode_query_request(cql: str) -> bytes:
    return _encode_field_string(1, cql)


# ── Proto decoding helpers ───────────────────────────────────────────

def _decode_varint(data: bytes, offset: int) -> tuple:
    value = 0
    shift = 0
    while offset < len(data):
        b = data[offset]
        value |= (b & 0x7F) << shift
        offset += 1
        if (b & 0x80) == 0:
            return value, offset
        shift += 7
    return value, offset

def _decode_fields(data: bytes) -> dict:
    """Decode protobuf fields into a dict of {field_number: value}."""
    fields = {}
    offset = 0
    while offset < len(data):
        tag, offset = _decode_varint(data, offset)
        field_number = tag >> 3
        wire_type = tag & 0x07

        if wire_type == 0:  # varint
            value, offset = _decode_varint(data, offset)
            fields[field_number] = value
        elif wire_type == 2:  # length-delimited
            length, offset = _decode_varint(data, offset)
            fields.setdefault(field_number, [])
            if isinstance(fields[field_number], list):
                fields[field_number].append(data[offset:offset + length])
            else:
                fields[field_number] = data[offset:offset + length]
            offset += length
        else:
            break  # skip unknown wire types
    return fields

def _decode_get_response(data: bytes) -> Optional[bytes]:
    fields = _decode_fields(data)
    found = fields.get(1, 0)
    if not found:
        return None
    value = fields.get(2)
    if isinstance(value, list):
        return value[0] if value else None
    return value

def _decode_set_response(data: bytes) -> bool:
    fields = _decode_fields(data)
    return bool(fields.get(1, 0))

def _decode_delete_response(data: bytes) -> bool:
    fields = _decode_fields(data)
    return bool(fields.get(1, 0))

def _decode_mget_response(data: bytes) -> List[Optional[bytes]]:
    fields = _decode_fields(data)
    results = []
    entries = fields.get(1, [])
    if isinstance(entries, list):
        for entry_data in entries:
            sub = _decode_fields(entry_data)
            found = sub.get(1, 0)
            if found:
                val = sub.get(2)
                results.append(val[0] if isinstance(val, list) else val)
            else:
                results.append(None)
    return results

def _decode_mset_response(data: bytes) -> bool:
    fields = _decode_fields(data)
    return bool(fields.get(1, 0))

def _decode_txn_begin_response(data: bytes) -> int:
    fields = _decode_fields(data)
    return fields.get(1, 0)

def _decode_txn_get_response(data: bytes) -> Optional[bytes]:
    fields = _decode_fields(data)
    found = fields.get(1, 0)
    if not found:
        return None
    value = fields.get(2)
    return value[0] if isinstance(value, list) else value

def _decode_txn_set_response(data: bytes) -> bool:
    return bool(_decode_fields(data).get(1, 0))

def _decode_txn_delete_response(data: bytes) -> bool:
    return bool(_decode_fields(data).get(1, 0))

def _decode_txn_commit_response(data: bytes) -> int:
    return _decode_fields(data).get(1, 0)

def _decode_query_response(data: bytes):
    fields = _decode_fields(data)
    total = fields.get(2, 0)
    rows = []
    entries = fields.get(1, [])
    if isinstance(entries, list):
        for entry_data in entries:
            sub = _decode_fields(entry_data)
            key = sub.get(1, [b""])[0].decode("utf-8") if isinstance(sub.get(1), list) else ""
            val = sub.get(2, [b""])[0] if isinstance(sub.get(2), list) else b""
            rows.append({"key": key, "value": val})
    return {"rows": rows, "total_count": total}
