# CleisBin Protocol Guide

This document describes the CleisBin binary wire protocol for client SDK developers. Cleis supports two transports:

1. **QUIC** (recommended, primary) — Default port `6383`. Built-in TLS, multiplexing, and low-latency.
2. **gRPC** (fallback) — Default port `6381`. Use when QUIC is unavailable (e.g., corporate firewalls blocking UDP).

All connections **require TLS**. Cleis does not accept unencrypted traffic.

---

## Transport: QUIC (Primary)

QUIC is the **recommended** transport for all Cleis clients. It provides built-in encryption, multiplexed streams, and lower latency than TCP+TLS.

- **Default port:** `6383`
- **ALPN identifier:** `cleisbin/1`
- **TLS:** Always enabled (QUIC mandates TLS 1.3). If the server has no configured cert/key, a self-signed certificate is generated at startup.
- **Multiplexing:** Each QUIC bidirectional stream carries one request-response pair. Open multiple streams for concurrent requests — no `correlation_id` needed.
- **Max concurrent streams per connection:** 256 (configurable)
- **Keep-alive interval:** 15 seconds (prevents NAT timeout)

The frame format on each QUIC stream is identical to the CleisBin frame format described below.

---

## Transport: TCP/TLS (Legacy)

Connect via TLS-encrypted TCP to the server port (default `6380`). TLS is **mandatory** — the server rejects plaintext connections.

Each TCP connection supports **multiplexed** request-response pairs via `correlation_id`. Clients can pipeline up to 256 concurrent requests per connection (configurable via `max_inflight_per_conn`).

> **Note:** Prefer QUIC over TCP. TCP is retained for environments where UDP is blocked.

---

## Transport: gRPC (Fallback)

Cleis exposes a full gRPC API on port `6381` (default). Use this **only when QUIC is unavailable** (e.g., environments that block UDP traffic). Both CleisBin and gRPC route through the same command dispatcher, ensuring identical behavior.

See the [gRPC API section](#grpc-api) below for service definitions.

---

## Frame Format

Every message (request and response) uses a fixed **20-byte header** followed by a variable-length payload.

### Header Layout

```
Offset  Size  Field            Description
──────  ────  ─────            ───────────
 0      2     Magic            0xC1 0xE1 (always)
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
| `0x01` | `FLAG_STREAM` | Frame is part of a streaming sequence (live queries, replication) |
| `0x02` | `FLAG_COMPRESS` | Payload is LZ4-frame-compressed after MessagePack encoding |
| `0x04` | `FLAG_TXN` | 8-byte TxnId is prepended to payload (see below) |
| `0x08` | `FLAG_LAST` | Final frame in a streaming sequence |

### Transaction ID Extension

When `FLAG_TXN` (`0x04`) is set:

```
Offset 20-27: TxnId (u64 LE)
Offset 28+:   MessagePack payload
```

`Payload Length` (bytes 16-19) includes both the 8-byte TxnId and the MessagePack body.

### Compression

When `FLAG_COMPRESS` (`0x02`) is set, the MessagePack payload (after any TxnId prefix) is LZ4-frame-compressed. Decompress before decoding MessagePack.

### Max Payload Size

Default maximum: **64 MB**. Frames exceeding this are rejected with `CodecError::PayloadTooLarge`.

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

All frames between `TXN_BEGIN` and `TXN_COMMIT` should have `FLAG_TXN` set with the `txn_id` in the payload prefix.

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
  ├── SUBSCRIBE { cql: "SUBSCRIBE TO users YIELD ALL" }  ──→
  ←── Ok { subscription_id: 7 }                         ──┤
  │                                                        │
  ←── STREAM { event: "INSERT", key: "users:dave", ... } ──┤  (FLAG_STREAM set)
  ←── STREAM { event: "UPDATE", key: "users:alice", ... } ──┤
  ←── STREAM { event: "DELETE", key: "users:bob" }       ──┤
  │                                                        │
  ├── UNSUBSCRIBE { subscription_id: 7 }                 ──→
  ←── Ok { ok: true }                                    ──┤
```

Stream frames have `FLAG_STREAM` (`0x01`) set. The server sends these unsolicited whenever a matching write commits. If the final frame in a sequence is sent, `FLAG_LAST` (`0x08`) is also set.

> **Backpressure:** If the client is not reading fast enough, stream events are dropped rather than blocking the write path.

---

## Connection Multiplexing

Each request carries a `correlation_id` (bytes 4-11). The server echoes the same `correlation_id` in the response. Clients can have up to 256 requests in flight simultaneously per connection.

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

When `[auth]` is enabled in the config, the first frame on a connection must be `AUTH`:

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

## gRPC API

Cleis exposes a full gRPC API on port `6381` as a **fallback** for environments where QUIC (UDP) is blocked. Both CleisBin and gRPC route through the same command dispatcher, ensuring identical behavior.

### Service: `cleis.v1.Cleis`

```protobuf
service Cleis {
  rpc Get(GetRequest) returns (GetResponse);
  rpc Set(SetRequest) returns (SetResponse);
  rpc Delete(DeleteRequest) returns (DeleteResponse);
  rpc MGet(MGetRequest) returns (MGetResponse);
  rpc MSet(MSetRequest) returns (MSetResponse);

  rpc TxnBegin(TxnBeginRequest) returns (TxnBeginResponse);
  rpc TxnGet(TxnGetRequest) returns (TxnGetResponse);
  rpc TxnSet(TxnSetRequest) returns (TxnSetResponse);
  rpc TxnDelete(TxnDeleteRequest) returns (TxnDeleteResponse);
  rpc TxnCommit(TxnCommitRequest) returns (TxnCommitResponse);
  rpc TxnAbort(TxnAbortRequest) returns (TxnAbortResponse);

  rpc Query(QueryRequest) returns (QueryResponse);
  rpc Subscribe(SubscribeRequest) returns (stream SubscribeEvent);
}
```

### Service: `cleis.admin.v1.Admin`

```protobuf
service Admin {
  rpc NodeInfo(NodeInfoRequest) returns (NodeInfoResponse);
  rpc ClusterInfo(ClusterInfoRequest) returns (ClusterInfoResponse);
  rpc ShardMap(ShardMapRequest) returns (ShardMapResponse);
  rpc SlowLog(SlowLogRequest) returns (SlowLogResponse);
  rpc TriggerSnapshot(TriggerSnapshotRequest) returns (TriggerSnapshotResponse);
  rpc IndexList(IndexListRequest) returns (IndexListResponse);
  rpc IndexBuildProgress(IndexBuildProgressRequest) returns (IndexBuildProgressResponse);
}
```

Full protobuf definitions are in:
- `proto/cleis.proto` — Client API
- `proto/admin.proto` — Admin API
- `proto/cluster.proto` — Internal cluster communication

---

## Implementing a Client

### Minimal Flow (Pseudocode)

```python
# 1. Connect
sock = tcp_connect("127.0.0.1", 6380)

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
4. **Compression:** If receiving a frame with `FLAG_COMPRESS`, decompress the payload with LZ4 before MessagePack decoding.
5. **Transaction state:** After `TXN_BEGIN`, set `FLAG_TXN` on all subsequent frames and prepend the 8-byte TxnId to the payload.
6. **Connection lifecycle:** On disconnect, all active transactions and subscriptions are automatically cleaned up.
