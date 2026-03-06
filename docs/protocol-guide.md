# CleisBin Protocol Guide

This document describes the CleisBin binary wire protocol for client SDK developers. Cleis supports two data transports:

1. **TCP/TLS** (primary) — Default port `6380`. TLS is mandatory; plaintext connections are rejected unless a separate `plaintext_port` is configured.
2. **QUIC** — Default port `6383` (derived from `grpc_port + 2`). Built-in TLS 1.3, multiplexing, and low-latency.

> **Note:** Administrative and cluster-internal operations use a separate gRPC API on port `6381` (default). See the [Admin & Cluster gRPC](#admin--cluster-grpc) section. The admin HTTP dashboard and Prometheus metrics are served on port `6382`.

All client data operations (GET, SET, DELETE, transactions, queries, subscriptions) use the CleisBin protocol exclusively — gRPC is **not** used for data operations.

---

## Transport: TCP/TLS (Primary)

Connect via TLS-encrypted TCP to the server port (default `6380`). TLS is **mandatory** — the server rejects plaintext connections. If no cert/key files are configured, a self-signed certificate is auto-generated at startup.

Each TCP connection supports **multiplexed** request-response pairs via `correlation_id`. Clients can pipeline concurrent requests per connection.

---

## Transport: QUIC

QUIC provides built-in encryption, multiplexed streams, and lower latency than TCP+TLS. Use it when UDP is not blocked by the network.

- **Default port:** `6383` (derived from `grpc_port + 2`)
- **ALPN identifier:** `cleisbin/1`
- **TLS:** Always enabled (QUIC mandates TLS 1.3). If the server has no configured cert/key, a self-signed certificate is generated at startup.
- **Multiplexing:** Each QUIC bidirectional stream carries one request-response pair. Open multiple streams for concurrent requests — no `correlation_id` needed.
- **Keep-alive interval:** 15 seconds (prevents NAT timeout)

The frame format on each QUIC stream is identical to the CleisBin frame format described below.

---

## Frame Format

Every message (request and response) uses a fixed **20-byte header** followed by a variable-length payload.

### Header Layout

```
Offset  Size  Field            Description
──────  ────  ─────            ───────────
 0      2     Magic            0xC1 0xE1 (little-endian)
 2      1     Version          0x01
 3      1     Flags            Bitfield (see below)
 4      8     Correlation ID   u64 LE — matches request to response
12      2     Code             u16 LE — Command code (request) or Response code (response)
14      2     Reserved         0x00 0x00
16      4     Payload Length   u32 LE — byte count of payload after header
20      N     Payload          MessagePack-encoded body
```

### Flags

| Bit | Constant | Description |
|---|---|---|
| `0x01` | `STREAM` | Frame is part of a streaming sequence (live queries, replication) |
| `0x02` | `COMPRESS` | Payload is LZ4-compressed after MessagePack encoding |
| `0x04` | `TXN` | 8-byte TxnId is prepended to payload (see below) |
| `0x08` | `LAST` | Final frame in a streaming sequence |
| `0x10` | `SYNC_ACK` | Request synchronous replication ack before responding. When set on a write (SET/DELETE/MSET), the server waits for peer quorum confirmation. Without this flag, replication is fire-and-forget regardless of the configured sync tier. |

### Transaction ID Extension

When `TXN` (`0x04`) is set:

```
Offset 20-27: TxnId (u64 LE)
Offset 28+:   MessagePack payload
```

`Payload Length` (bytes 16-19) includes both the 8-byte TxnId and the MessagePack body.

### Compression

When `COMPRESS` (`0x02`) is set, the MessagePack payload (after any TxnId prefix) is LZ4-compressed with size prepended. Decompress before decoding MessagePack.

### Max Payload Size

Default maximum: **64 MiB**. Frames exceeding this are rejected with `PayloadTooLarge`.

---

## Command Codes

### Data Operations

| Code | Name | Request Payload | Response Payload |
|---|---|---|---|
| `0x0001` | `GET` | `{ key: str }` | `{ value: Value \| null }` |
| `0x0002` | `SET` | `{ key: str, value: bytes, ttl_seconds?: u64 }` | `{ ok: bool }` |
| `0x0003` | `DELETE` | `{ key: str }` | `{ deleted: bool }` |
| `0x0004` | `EXISTS` | `{ key: str }` | `{ exists: bool }` |
| `0x0010` | `MGET` | `{ keys: [str] }` | `{ values: [Value \| null] }` |
| `0x0011` | `MSET` | `{ entries: [{key, value, ttl_seconds?}] }` | `{ ok: bool }` |

### Transaction Operations

| Code | Name | Request Payload | Response Payload |
|---|---|---|---|
| `0x0020` | `TXN_BEGIN` | `{ timeout_ms?: u64 }` | `{ txn_id: u64 }` |
| `0x0021` | `TXN_COMMIT` | `{}` | `{ commit_ts: u64 }` |
| `0x0022` | `TXN_ABORT` | `{}` | `{ ok: bool }` |
| `0x0023` | `TXN_GET` | `{ key: str }` | `{ value: Value \| null }` |
| `0x0024` | `TXN_SET` | `{ key: str, value: bytes, ttl_seconds?: u64 }` | `{ ok: bool }` |
| `0x0025` | `TXN_DELETE` | `{ key: str }` | `{ deleted: bool }` |
| `0x0026` | `TXN_EXEC` | `{ ops: [...] }` | `{ results: [...] }` |

### CQL Operations

| Code | Name | Request Payload | Response Payload |
|---|---|---|---|
| `0x0030` | `QUERY` | `{ cql: str }` | `{ rows: [{key, value}], count: u64 }` |
| `0x0031` | `SUBSCRIBE` | `{ cql: str }` | Stream of `{ event, key, old?, new? }` |
| `0x0032` | `UNSUBSCRIBE` | `{ subscription_id: u64 }` | `{ ok: bool }` |

### Admin / Utility

| Code | Name | Request Payload | Response Payload |
|---|---|---|---|
| `0x00F0` | `PING` | `{}` | `{ pong: "PONG" }` |
| `0x00F1` | `INFO` | `{ section?: str }` | `{ info: Map }` |
| `0x00F2` | `AUTH` | `{ username: str, password: str }` | `{ ok: bool, token?: str }` |
| `0x00F3` | `CLUSTER_INFO` | `{}` | `{ nodes: [...], shard_map_version: u64 }` |
| `0x00F4` | `DBSIZE` | `{}` | `{ count: u64 }` |
| `0x00F5` | `SLOWLOG` | `{ count?: u64 }` | `{ entries: [...] }` |
| `0x00F6` | `CONFIG` | `{}` | `{ config: Map }` |
| `0x00F7` | `FLUSHDB` | `{}` | `{ ok: bool }` |

All payloads are MessagePack-encoded.

---

## Response Codes

The `Code` field (bytes 12-13) in response frames contains one of these values:

| Code | Name | Description |
|---|---|---|
| `0x0000` | `Ok` | Success |
| `0x0001` | `NotFound` | Key does not exist |
| `0x0002` | `TxnConflict` | Write-write conflict; transaction auto-aborted |
| `0x0003` | `Expired` | Key exists but TTL expired |
| `0x0004` | `AlreadyExists` | `SET ... IF NOT EXISTS` failed |
| `0x0010` | `AuthRequired` | Must `AUTH` before issuing commands |
| `0x0011` | `AuthFailed` | Bad credentials |
| `0x0012` | `PermissionDenied` | ACL blocks this operation |
| `0x0020` | `BadRequest` | Malformed payload or unknown command |
| `0x0021` | `SyntaxError` | CQL parse error (details in payload) |
| `0x00FE` | `ServerBusy` | Shard backpressure — client should retry |
| `0x00FF` | `InternalError` | Unexpected server error |

---

## Transaction Flow

### Happy Path

```
Client                         Server
  ├── TXN_BEGIN { timeout_ms: 30000 }  ──→
  ←── Ok { txn_id: 42 }               ──┤
  │                                      │
  ├── TXN_GET { key: "balance:alice" } ──→   (reads at snapshot)
  ←── Ok { value: 100 }               ──┤
  │                                      │
  ├── TXN_SET { key: "balance:alice", value: 80 }  ──→
  ←── Ok { ok: true }                 ──┤
  │                                      │
  ├── TXN_COMMIT {}                    ──→   (checks conflicts + commits)
  ←── Ok { commit_ts: 1709123456789 }  ──┤
```

All frames between `TXN_BEGIN` and `TXN_COMMIT` should have the `TXN` flag (0x04) set with the `txn_id` in the payload prefix.

### Conflict

```
Client                         Server
  ├── TXN_COMMIT {}                    ──→
  ←── TxnConflict { message: "..." }   ──┤   (transaction auto-aborted)
```

After a conflict, the transaction is destroyed. The client must start a new `TXN_BEGIN`.

### Abort

```
Client                         Server
  ├── TXN_ABORT {}                     ──→
  ←── Ok { ok: true }                 ──┤
```

### Auto-Abort on Disconnect

If a client disconnects while a transaction is open, the server automatically aborts it.

### Timeout

Transactions auto-abort after their `timeout_ms` (default 30s). The server runs a background reaper every 1 second.

---

## Streaming (Live Queries)

### Subscribe

```
Client                         Server
  ├── SUBSCRIBE { cql: "SELECT * FROM users WHERE $.active = true" }  ──→
  ←── Ok { subscription_id: 7 }                                      ──┤
  │                                                                     │
  ←── STREAM { event: "INSERT", key: "users:dave", ... }              ──┤  (STREAM flag set)
  ←── STREAM { event: "UPDATE", key: "users:alice", ... }             ──┤
  ←── STREAM { event: "DELETE", key: "users:bob" }                    ──┤
  │                                                                     │
  ├── UNSUBSCRIBE { subscription_id: 7 }                              ──→
  ←── Ok { ok: true }                                                 ──┤
```

Stream frames have the `STREAM` flag (`0x01`) set. The server sends these unsolicited whenever a matching write commits. If the final frame in a sequence is sent, the `LAST` flag (`0x08`) is also set.

> **Backpressure:** If the client is not reading fast enough, stream events are dropped rather than blocking the write path.

---

## Connection Multiplexing

Each request carries a `correlation_id` (bytes 4-11). The server echoes the same `correlation_id` in the response. Clients can have multiple requests in flight simultaneously per connection.

```
Client                            Server
  ├── [corr=1] GET "key_a"   ──→
  ├── [corr=2] GET "key_b"   ──→     (pipelined)
  ├── [corr=3] SET "key_c"   ──→
  ←── [corr=2] Ok { ... }    ──┤     (responses may arrive out of order)
  ←── [corr=1] Ok { ... }    ──┤
  ←── [corr=3] Ok { ... }    ──┤
```

---

## Authentication Flow

When authentication is enabled, the first frame on a connection must be `AUTH`:

```
Client                         Server
  ├── AUTH { username: "app", password: "secret" }  ──→
  ←── Ok { ok: true, token: "..." }                ──┤
  │                                                   │
  ├── GET { key: "mykey" }                           ──→   (allowed)
  ←── Ok { value: ... }                             ──┤
```

If a non-AUTH command is sent before authenticating:

```
  ←── AuthRequired (0x0010)  ──┤
```

---

## Admin & Cluster gRPC

Cleis exposes gRPC services on port `6381` (default) for:

1. **Admin** — Server monitoring, metrics, slow log, snapshot triggers, index listing
2. **Cluster** — Internal Raft RPCs (AppendEntries, Vote, InstallSnapshot) and shard migration

Data operations (GET, SET, DELETE, queries, transactions, subscriptions) are **not** available over gRPC — they use the CleisBin protocol exclusively (TCP or QUIC).

Full protobuf definitions are in:
- `proto/admin.proto` — Admin API
- `proto/cluster.proto` — Internal cluster communication

The admin HTTP server on port `6382` provides a web dashboard, Prometheus `/metrics`, stats API, slow log, and other operational endpoints over HTTP.

---

## Implementing a Client

### Minimal Flow (Pseudocode)

```python
# 1. Connect via TLS
sock = tls_connect("127.0.0.1", 6380)

# 2. Build a GET request
payload = msgpack_encode({"key": "mykey"})
header = pack("<2sBBQHHI",
    b"\xC1\xE1",    # magic
    0x01,            # version
    0x00,            # flags
    1,               # correlation_id
    0x0001,          # command: GET
    0x0000,          # reserved
    len(payload)     # payload length
)
sock.send(header + payload)

# 3. Read response
resp_header = sock.recv(20)
magic, ver, flags, corr_id, code, _, payload_len = unpack("<2sBBQHHI", resp_header)
resp_payload = sock.recv(payload_len)

# 4. Decode
if code == 0x0000:  # Ok
    result = msgpack_decode(resp_payload)
    print(result["value"])
elif code == 0x0001:  # NotFound
    print("(nil)")
```

### Key Implementation Notes

1. **Byte order:** All multi-byte integers are **little-endian**.
2. **MessagePack:** Use any standard MessagePack library for payload encoding/decoding.
3. **Correlation IDs:** Assign unique IDs to each request for multiplexing.
4. **Compression:** If receiving a frame with `COMPRESS`, decompress the payload with LZ4 (size-prepended format) before MessagePack decoding.
5. **Transaction state:** After `TXN_BEGIN`, set the `TXN` flag on all subsequent frames and prepend the 8-byte TxnId to the payload.
6. **Sync replication:** Set the `SYNC_ACK` flag on writes that require synchronous quorum acknowledgment.
7. **Connection lifecycle:** On disconnect, all active transactions and subscriptions are automatically cleaned up.
