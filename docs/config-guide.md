# Cleis Configuration Guide

Cleis is configured via a TOML file, typically `cleis.toml`. Pass the path at startup:

```bash
cleis-server --config /etc/cleis/cleis.toml
```

All values have sensible defaults — an empty file (or no file) starts a single-node server on `0.0.0.0:6380`.

---

## `[server]`

Network listener settings.

| Key | Type | Default | Description |
|---|---|---|---|
| `bind_address` | string | `"0.0.0.0"` | IP address to bind all listeners |
| `port` | u16 | `6380` | CleisBin TCP port |
| `grpc_port` | u16 | `6381` | gRPC API port |
| `admin_port` | u16 | `6382` | Admin HTTP port (Prometheus, dashboard) |
| `max_connections` | usize | `10000` | Maximum concurrent TCP connections |
| `max_inflight_per_conn` | u32 | `256` | Max pipelined requests per connection |
| `idle_timeout` | duration | `"300s"` | Close idle connections after this |

```toml
[server]
bind_address = "0.0.0.0"
port = 6380
grpc_port = 6381
admin_port = 6382
max_connections = 10000
```

---

## `[engine]`

Sharding and threading configuration. These values are set once at first startup and **cannot be changed** after data has been written.

| Key | Type | Default | Description |
|---|---|---|---|
| `shard_count` | u16 | `1024` | Number of shards. Must be a power of 2 |
| `worker_threads` | usize | `0` | Tokio worker threads. `0` = auto-detect (num_cpus) |
| `shard_channel_capacity` | usize | `8192` | Bounded mpsc channel per shard. When full, clients get `ServerBusy` |
| `shard_busy_timeout` | duration | `"5s"` | Time before returning `ServerBusy` to client |

```toml
[engine]
shard_count = 1024
shard_channel_capacity = 8192
```

---

## `[memory]`

Memory limits and eviction.

| Key | Type | Default | Description |
|---|---|---|---|
| `max_memory` | string | `"0"` | Memory limit. `0` = unlimited. Examples: `"4GB"`, `"512MB"` |
| `eviction_policy` | string | `"noeviction"` | Policy when memory is full (see below) |
| `lru_sample_size` | usize | `5` | Keys sampled per eviction cycle (for LRU/LFU) |

### Eviction Policies

| Value | Behavior |
|---|---|
| `noeviction` | Reject writes with `ServerBusy` when memory is full |
| `volatile-ttl` | Evict keys with TTL set, nearest expiry first |
| `allkeys-lru` | Evict least-recently-used keys (approximated via random sampling) |
| `allkeys-lfu` | Evict least-frequently-used keys (approximated via random sampling) |

```toml
[memory]
max_memory = "4GB"
eviction_policy = "allkeys-lru"
lru_sample_size = 5
```

---

## `[storage]`

Persistence backend configuration.

| Key | Type | Default | Description |
|---|---|---|---|
| `backend` | string | `"wal"` | Storage backend: `"inmemory"`, `"wal"`, or `"rocksdb"` |
| `data_dir` | string | `"./data"` | Directory for WAL files, snapshots, and RocksDB data |
| `fsync_policy` | string | `"every_second"` | WAL fsync frequency (see below) |
| `wal_max_file_size` | string | `"256MB"` | Max WAL file size before rotation |
| `snapshot_interval` | duration | `"300s"` | Auto-snapshot interval |
| `snapshot_min_wal_entries` | u64 | `10000` | Only snapshot if WAL has this many new entries |

### Backend Options

| Backend | Description |
|---|---|
| `inmemory` | No persistence. Data lost on restart. For testing only. |
| `wal` | Default. WAL + periodic snapshots. Recovery: snapshot + WAL replay. |
| `rocksdb` | RocksDB-backed. Requires `--features rocksdb` at build time. |

### Fsync Policies

| Policy | Durability | Performance |
|---|---|---|
| `every_write` | No data loss | ~10x slower |
| `every_second` | Up to 1s data loss on crash | Default, good balance |
| `os_default` | OS-dependent (unbounded loss window) | Fastest |

```toml
[storage]
backend = "wal"
data_dir = "./data"
fsync_policy = "every_second"
wal_max_file_size = "256MB"
snapshot_interval = "300s"
```

---

## `[tls]`

TLS certificate configuration. TLS is **always enabled** — Cleis does not accept unencrypted connections. If no cert/key files are provided, a self-signed certificate is automatically generated at startup.

| Key | Type | Default | Description |
|---|---|---|---|
| `cert_file` | string | `""` | Path to PEM certificate. Empty = auto-generate self-signed |
| `key_file` | string | `""` | Path to PEM private key. Empty = auto-generate self-signed |
| `ca_file` | string | `""` | CA file for mTLS client verification (optional) |

> **Note:** Self-signed certificates are suitable for development. For production, always configure `cert_file` and `key_file` with proper certificates.

```toml
[tls]
cert_file = "/etc/cleis/tls/server.crt"
key_file = "/etc/cleis/tls/server.key"
ca_file = "/etc/cleis/tls/ca.crt"   # for mTLS
```

---

## `[auth]`

Authentication and access control lists (ACL).

| Key | Type | Default | Description |
|---|---|---|---|
| `enabled` | bool | `false` | Require AUTH before accepting commands |

### User Definitions

Users are defined as array-of-tables under `[[auth.users]]`:

| Key | Type | Description |
|---|---|---|
| `username` | string | Login username |
| `password_hash` | string | Argon2id hash of the password |
| `commands` | string[] | Allowed commands. `["*"]` = all |
| `denied_commands` | string[] | Explicitly denied commands (takes priority) |
| `key_patterns` | string[] | Glob patterns for allowed keys. `["*"]` = all |
| `namespaces` | string[] | Allowed CQL collections |

```toml
[auth]
enabled = true

[[auth.users]]
username = "admin"
password_hash = "$argon2id$v=19$m=65536,t=3,p=4$..."
commands = ["*"]
key_patterns = ["*"]

[[auth.users]]
username = "app"
password_hash = "$argon2id$v=19$m=65536,t=3,p=4$..."
commands = ["GET", "SET", "DELETE", "QUERY"]
key_patterns = ["users:*", "sessions:*"]
namespaces = ["users", "sessions"]
```

---

## `[cluster]`

Distributed operation. Cleis supports two modes: **single** (standalone) and **swarm** (multi-master).

| Key | Type | Default | Description |
|---|---|---|---|
| `mode` | string | `"single"` | `"single"` or `"swarm"` |
| `node_id` | u64 | `0` | Unique node ID. `0` = auto-generate |
| `default_sync` | string | `"async"` | Default consistency tier: `"async"`, `"strict"`, `"acid"` |
| `peer_nodes` | string[] | `[]` | Peer addresses for swarm mode (e.g., `["10.0.0.2:6390"]`) |
| `sync_port` | u16 | `6390` | QUIC port for swarm sync communication |
| `quorum_size` | usize | `0` | Required ACKs for strict/acid tier. `0` = auto (majority) |
| `lock_timeout_ms` | u64 | `500` | Distributed lock timeout for strict tier |
| `lock_retry_count` | u32 | `3` | Max lock acquisition retries |
| `lock_retry_backoff_ms` | u64 | `50` | Backoff between lock retries |
| `max_concurrent_syncs` | usize | `256` | Max outbound sync operations |
| `max_inbound_syncs` | usize | `256` | Max inbound sync operations |
| `snapshot_batch_size` | usize | `1000` | Entries per batch during bootstrap transfer |

### Swarm Consistency Tiers

| Tier | Behavior |
|---|---|
| `async` | Fire-and-forget last-writer-wins. Fastest. Eventual consistency. |
| `strict` | Per-key distributed lock. Linearizable single-key operations. |
| `acid` | Full 2PC protocol. ACID multi-key transactions across the cluster. |

```toml
[cluster]
mode = "swarm"
node_id = 1
default_sync = "strict"
peer_nodes = ["10.0.0.2:6390", "10.0.0.3:6390"]
sync_port = 6390
quorum_size = 2
lock_timeout_ms = 500
```

### Gossip Settings

```toml
[cluster.gossip]
bind_port = 7380
probe_interval = "200ms"
ping_timeout = "100ms"
suspicion_timeout = "2s"
```

### Raft Settings

```toml
[cluster.raft]
election_timeout_min = "150ms"
election_timeout_max = "300ms"
heartbeat_interval = "50ms"
```

---

## `[logging]`

Structured logging via `tracing`.

| Key | Type | Default | Description |
|---|---|---|---|
| `level` | string | `"info"` | Log level: `"trace"`, `"debug"`, `"info"`, `"warn"`, `"error"` |
| `format` | string | `"json"` | Output format: `"json"` or `"pretty"` |
| `otlp_endpoint` | string | `""` | OTLP collector URL for distributed tracing |

```toml
[logging]
level = "info"
format = "json"
otlp_endpoint = "http://localhost:4317"
```

---

## `[metrics]`

Observability export.

| Key | Type | Default | Description |
|---|---|---|---|
| `prometheus_enabled` | bool | `true` | Expose Prometheus metrics on `admin_port` at `/metrics` |

```toml
[metrics]
prometheus_enabled = true
```

---

## Full Example

```toml
[server]
bind_address = "0.0.0.0"
port = 6380
grpc_port = 6381
admin_port = 6382
max_connections = 10000

[engine]
shard_count = 1024
shard_channel_capacity = 8192

[memory]
max_memory = "8GB"
eviction_policy = "allkeys-lru"

[storage]
backend = "wal"
data_dir = "/var/lib/cleis"
fsync_policy = "every_second"
snapshot_interval = "300s"

[tls]
enabled = true
cert_file = "/etc/cleis/tls/server.crt"
key_file = "/etc/cleis/tls/server.key"

[auth]
enabled = true

[[auth.users]]
username = "admin"
password_hash = "$argon2id$v=19$m=65536,t=3,p=4$..."
commands = ["*"]
key_patterns = ["*"]

[cluster]
mode = "swarm"
node_id = 1
default_sync = "strict"
peer_nodes = ["10.0.0.2:6390", "10.0.0.3:6390"]

[logging]
level = "info"
format = "json"

[metrics]
prometheus_enabled = true
```
