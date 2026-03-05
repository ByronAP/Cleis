# Cleis User Guide

Cleis is a high-performance in-memory key-value store built in Rust. It features multi-threaded sharded storage, MVCC snapshot-isolation transactions, and a native query language (CQL).

---

## Quick Start

### Build

```bash
cargo build --workspace --release
```

### Run the Server

```bash
# With default settings (binds to 0.0.0.0:6380)
cargo run -p cleis-server --release

# With a config file
cargo run -p cleis-server --release -- --config config/cleis.toml
```

### Connect via CLI

```bash
cargo run -p cleis-cli --release

# Or specify host/port
cargo run -p cleis-cli --release -- -H 127.0.0.1 -p 6380
```

You'll see the interactive REPL prompt:

```
Connecting to 127.0.0.1:6380...
Connected. Type 'help' for commands, 'quit' to exit.
cleis>
```

---

## Basic Key-Value Operations

### SET / GET / DEL

```
cleis> SET mykey "hello world"
OK

cleis> GET mykey
{
  "value": "hello world"
}

cleis> DEL mykey
OK

cleis> GET mykey
(nil)
```

### EXISTS

```
cleis> SET counter 42
OK

cleis> EXISTS counter
{
  "exists": true
}
```

### MGET / MSET (Multi-Key)

```
cleis> MSET user:1 alice user:2 bob user:3 carol
OK

cleis> MGET user:1 user:2 user:3
{
  "values": ["alice", "bob", "carol"]
}
```

---

## Key Naming

Keys use a `namespace:name` convention. The namespace acts as a "collection" for CQL queries:

```
users:alice       → namespace "users", key "alice"
sessions:abc123   → namespace "sessions", key "abc123"
cache:page:home   → namespace "cache", key "page:home"
```

When using CQL `SELECT ... FROM users`, it queries all keys with namespace `users`.

---

## TTL (Time-To-Live)

Set a key with an expiration time in seconds:

```
cleis> SET session:token "abc123" TTL 3600
OK
```

After 3600 seconds the key is automatically deleted.

Cleis also supports **sliding TTL** (idle timeout) — the expiry resets on every read. This is configured programmatically via the `TtlPolicy` type.

---

## Transactions

Cleis provides **MVCC snapshot-isolation transactions**. All reads within a transaction see a consistent snapshot; write-write conflicts are detected at commit time.

### Basic Transaction Flow

```
cleis> BEGIN
OK (txn_id: 42)

cleis(txn)> GET balance:alice
{
  "value": 100
}

cleis(txn)> SET balance:alice 80
OK

cleis(txn)> SET balance:bob 120
OK

cleis(txn)> COMMIT
OK (commit_ts: 1709123456789)
```

### Conflict Handling

If another client modifies a key you're writing to, the commit fails:

```
cleis(txn)> COMMIT
TRANSACTION CONFLICT — auto-aborted.
```

When a conflict occurs, the transaction is automatically aborted. You must retry the entire transaction from `BEGIN`.

### Rollback

```
cleis(txn)> ROLLBACK
OK
```

### Transaction Timeout

Transactions auto-abort after 30 seconds (configurable). If you're using the CleisBin protocol directly, you can set a custom timeout:

```
TxnBegin { timeout_ms: 60000 }  // 60 seconds
```

---

## CQL — Cleis Query Language

CQL is a SQL-like query layer for working with collections of keys.

### SELECT

```sql
-- Get all fields from all users
SELECT * FROM users

-- Get specific fields
SELECT $.name, $.email FROM users

-- Filter with WHERE
SELECT * FROM users WHERE $.age > 25

-- Sort and limit
SELECT * FROM users WHERE $.active = true ORDER BY $.created_at DESC LIMIT 10
```

### Predicates

| Operator | Example |
|---|---|
| `=`, `!=` | `$.status = "active"` |
| `>`, `>=`, `<`, `<=` | `$.age >= 18` |
| `AND`, `OR`, `NOT` | `$.age > 18 AND $.verified = true` |
| `IN` | `$.role IN ("admin", "moderator")` |
| `BETWEEN` | `$.score BETWEEN 80 AND 100` |
| `MATCHES` | `$.name MATCHES "^J.*"` (regex) |

### Field Paths

CQL uses JSONPath-like syntax to access nested fields:

```sql
$.name              -- top-level field
$.address.city      -- nested object
$.tags[0]           -- array index
```

### Time-Travel Reads

Read data as it existed at a past timestamp:

```sql
SELECT * FROM users AS OF TIMESTAMP NOW() - 1h
SELECT * FROM orders AS OF TIMESTAMP NOW() - 30m
```

Duration suffixes: `s` (seconds), `m` (minutes), `h` (hours), `d` (days).

### Direct Key Operations via CQL

```sql
GET "users:alice"
SET "users:alice" {"name": "Alice", "age": 30}
DELETE "users:alice"
```

---

## Secondary Indexes

Indexes accelerate queries on specific fields. Without an index, `SELECT ... WHERE` performs a full scan.

### Create an Index

```sql
-- Hash index: fast equality lookups (O(1))
CREATE INDEX idx_email ON users USING HASH ($.email)

-- BTree index: range queries + sorted iteration (O(log N))
CREATE INDEX idx_age ON users USING BTREE ($.age)

-- Full-text index: text search via MATCHES (requires --features fulltext)
CREATE INDEX idx_bio ON users USING FULLTEXT ($.bio)
```

### Index Types

| Type | Best For | Operations |
|---|---|---|
| `HASH` | Equality lookups (`=`) | O(1) point lookup |
| `BTREE` | Range queries (`>`, `<`, `BETWEEN`, `ORDER BY`) | O(log N) scan |
| `FULLTEXT` | Text search (`MATCHES`) | Inverted index lookup |

### Drop an Index

```sql
DROP INDEX idx_email ON users
```

### Index Build

When you create an index on a collection that already has data, Cleis builds the index in the background. During building, the index is updated on every write (dual-write). Queries only use the index after it reaches `Ready` state. Monitor progress via the admin gRPC `IndexBuildProgress` call.

---

## Live Subscriptions

Subscribe to real-time change events on a collection:

```sql
-- Watch all changes to users
SUBSCRIBE TO users YIELD ALL

-- Watch only inserts of active users
SUBSCRIBE TO users WHERE $.active = true YIELD INSERT

-- Watch deletes
SUBSCRIBE TO orders YIELD DELETE
```

Events are streamed to the client as they happen:

```json
{ "event": "INSERT", "key": "users:dave", "new": {"name": "Dave", "age": 28} }
{ "event": "UPDATE", "key": "users:alice", "old": {"age": 30}, "new": {"age": 31} }
{ "event": "DELETE", "key": "users:bob" }
```

### Unsubscribe

```sql
UNSUBSCRIBE 42
```

Subscriptions are also automatically cleaned up when the client disconnects.

> **Note:** If the client reads events too slowly, events are dropped (never blocking the write path). The `live_query_events_dropped_total` Prometheus metric tracks this.

---

## Memory Management

### Max Memory

Set a memory limit in the config:

```toml
[memory]
max_memory = "4GB"
```

When the limit is reached, behavior depends on the eviction policy.

### Eviction Policies

| Policy | Behavior |
|---|---|
| `noeviction` | Reject writes with `ServerBusy` when full |
| `volatile-ttl` | Evict keys with TTL set, nearest expiry first |
| `allkeys-lru` | Evict least-recently-used keys (sampled) |
| `allkeys-lfu` | Evict least-frequently-used keys (sampled) |

---

## Cluster Mode (Swarm)

Cleis supports multi-master distributed operation via **Swarm Mode**.

### Enable Swarm

```toml
[cluster]
mode = "swarm"
peer_nodes = ["10.0.0.2:6390", "10.0.0.3:6390"]
default_sync = "async"
```

### Consistency Tiers

| Tier | Behavior | Use Case |
|---|---|---|
| `async` | Fire-and-forget LWW. Fastest. Eventual consistency. | Caches, counters |
| `strict` | Per-key distributed lock. Linearizable single-key. | Session stores |
| `acid` | Full 2PC. ACID multi-key transactions. | Financial data |

The default tier is set in config; individual operations can override it.

---

## Admin gRPC API

Cleis exposes an administrative gRPC API on port `6382` (default) for cluster management, monitoring, and operational tasks. Data operations (GET, SET, DELETE, queries, transactions) use the CleisBin protocol exclusively.

The admin protobuf definitions are in `proto/admin.proto`:

```protobuf
service Admin {
  rpc GetNodeInfo(NodeInfoRequest) returns (NodeInfoResponse);
  rpc GetShardMap(ShardMapRequest) returns (ShardMapResponse);
  rpc GetSlowLog(SlowLogRequest) returns (SlowLogResponse);
  // ... cluster management RPCs
}
```

Use tools like `grpcurl` or Postman to interact with the admin API for operational tasks.

---

## Persistence

### Default: WAL + Snapshots

Cleis persists data via a Write-Ahead Log with periodic snapshots:

- **WAL** — Every committed write is appended to the WAL before acknowledging the client.
- **Snapshots** — Periodic snapshots capture the full state of each shard, allowing WAL compaction.
- **Recovery** — On restart, Cleis loads the latest snapshot and replays WAL entries since that snapshot.

### Fsync Policies

| Policy | Durability | Performance |
|---|---|---|
| `every_write` | No data loss | ~10x slower |
| `every_second` | Up to 1s loss on crash | Default, balanced |
| `os_default` | OS-dependent | Fastest |

### Alternative: RocksDB

Enable with `--features rocksdb` and set `backend = "rocksdb"` in config:

```toml
[storage]
backend = "rocksdb"
data_dir = "./data"
```

---

## Monitoring

### Prometheus Metrics

Exposed on the admin port (default `6382`) at `/metrics`:

```bash
curl http://localhost:6382/metrics
```

Key metrics include:
- `cleis_shard_ops_total` — per-shard operation counts
- `cleis_txn_active_count` — active transactions
- `cleis_connections_active` — connected clients
- `cleis_memory_used_bytes` — memory usage
- `cleis_cql_query_duration_seconds` — query latency histogram

### OpenTelemetry

Configure OTLP trace export:

```toml
[logging]
otlp_endpoint = "http://localhost:4317"
```

---

## CLI Command Reference

| Command | Syntax | Description |
|---|---|---|
| `PING` | `PING` | Test server connection |
| `GET` | `GET <key>` | Get value for key |
| `SET` | `SET <key> <value>` | Set key to value |
| `DEL` | `DEL <key>` | Delete a key |
| `EXISTS` | `EXISTS <key>` | Check if key exists |
| `MGET` | `MGET <k1> <k2> ...` | Get multiple keys |
| `MSET` | `MSET <k1> <v1> ...` | Set multiple key-value pairs |
| `QUERY` | `QUERY <cql>` | Execute a CQL query |
| `BEGIN` | `BEGIN` | Start a transaction |
| `COMMIT` | `COMMIT` | Commit the transaction |
| `ROLLBACK` | `ROLLBACK` | Abort the transaction |
| `QUIT` | `QUIT` | Exit the REPL |
