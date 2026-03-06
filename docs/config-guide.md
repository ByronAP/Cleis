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
| `port` | u16 | `6380` | CleisBin TCP/TLS port |
| `plaintext_port` | u16 | `0` | Optional plaintext TCP port. `0` = disabled (TLS only) |
| `grpc_port` | u16 | `6381` | gRPC port (admin + cluster-internal RPCs). QUIC binds to `grpc_port + 2` |
| `admin_port` | u16 | `6382` | Admin HTTP port (dashboard, Prometheus `/metrics`, stats API) |
| `max_connections` | usize | `10000` | Maximum concurrent TCP connections |
| `session_idle_timeout_secs` | u64 | `300` | Close idle connections after this many seconds. `0` = disabled |
| `max_transactions_per_connection` | u64 | `0` | Max transactions per connection before close. `0` = unlimited |
| `worker_threads` | usize | `0` | Tokio worker threads. `0` = auto-detect (capped for containers via cgroups) |
| `admin_tls` | table | — | Optional TLS config for admin HTTP (see below) |

### Admin TLS

When present, the admin HTTP server binds with TLS. When absent (default), admin HTTP uses plaintext.

| Key | Type | Description |
|---|---|---|
| `cert_file` | string | Path to PEM-encoded TLS certificate |
| `key_file` | string | Path to PEM-encoded TLS private key |
| `ca_file` | string | Optional CA file for mutual TLS |

```toml
[server]
bind_address = "0.0.0.0"
port = 6380
grpc_port = 6381
admin_port = 6382
max_connections = 10000
session_idle_timeout_secs = 300
worker_threads = 0  # auto-detect

[server.admin_tls]
cert_file = "/etc/cleis/tls/admin.crt"
key_file = "/etc/cleis/tls/admin.key"
```

> **Note:** TLS for client-facing ports (TCP, QUIC, gRPC) is always enabled. If no cert/key files are configured, a self-signed certificate is auto-generated at startup. The `plaintext_port` can optionally expose an unencrypted listener for development.

---

## `[engine]`

Sharding, execution mode, and key/value size limits.

| Key | Type | Default | Description |
|---|---|---|---|
| `shard_count` | u16 | `64` | Number of shards |
| `shard_channel_capacity` | usize | `4096` | Bounded mpsc channel per shard. When full, clients get `ServerBusy` |
| `execution_mode` | string | `"auto"` | `"auto"`, `"inline"`, or `"channeled"` (see below) |
| `max_key_size_bytes` | usize | `1024` | Maximum key size (1 KB) |
| `max_value_size_bytes` | usize | `1048576` | Maximum value size (1 MB) |
| `default_ttl_seconds` | u64 | `0` | Default TTL for keys without explicit TTL. `0` = no default TTL |
| `eviction_policy` | string | `"allkeys-lru"` | Policy when memory is full (see below) |
| `eviction_sample_size` | usize | `5` | Random keys sampled per eviction cycle (for LRU/LFU) |

### Execution Modes

| Mode | Behavior |
|---|---|
| `auto` | Use `inline` on ≤2 cores, `channeled` on 3+ (default) |
| `inline` | All ops processed directly on the connection task. Best for low-core |
| `channeled` | GETs are inline; SETs go through mpsc channel to shard task. Best for multi-core |

### Eviction Policies

| Value | Behavior |
|---|---|
| `allkeys-lru` | Evict least-recently-used keys, approximated via random sampling **(default)** |
| `allkeys-lfu` | Evict least-frequently-used keys, approximated via random sampling |
| `volatile-ttl` | Evict keys with TTL set, nearest expiry first |
| `noeviction` | Reject writes with `ServerBusy` when memory is full |

```toml
[engine]
shard_count = 64
shard_channel_capacity = 4096
execution_mode = "auto"
eviction_policy = "allkeys-lru"
max_key_size_bytes = 1024
max_value_size_bytes = 1048576
```

---

## `[memory]`

Memory limits.

| Key | Type | Default | Description |
|---|---|---|---|
| `max_memory_bytes` | u64 | `0` | Memory limit in bytes. `0` = unlimited |

```toml
[memory]
max_memory_bytes = 4294967296  # 4 GB
```

When the limit is reached, behavior depends on the eviction policy configured in `[engine]`.

---

## `[storage]`

Tiered storage and persistence configuration.

Cleis uses a three-tier storage model:
1. **In-memory** — Primary data store (always active)
2. **WAL + Snapshots** — Write-ahead log with periodic snapshots for crash recovery
3. **Sled disk-tier** — Cold storage for evicted keys (optional, enabled by default)

| Key | Type | Default | Description |
|---|---|---|---|
| `tiered_storage` | bool | `true` | Enable sled-backed cold storage for evicted keys |
| `data_dir` | string | `"/data/cleis/cold"` | Directory for WAL files, snapshots, and sled data |
| `max_disk_bytes` | u64 | `0` | Maximum disk usage in bytes. `0` = unlimited |
| `wal_enabled` | bool | `true` | Enable Write-Ahead Log for crash recovery |
| `snapshot_interval_secs` | u64 | `300` | Interval between automatic snapshots (5 minutes) |

### Recovery Model

On startup, Cleis loads the latest per-shard snapshot and replays WAL entries from the snapshot's sequence number forward. WAL records use a self-describing framed format with CRC32 integrity checks. Snapshots use bincode serialization with atomic write (temp file + rename).

```toml
[storage]
tiered_storage = true
data_dir = "/var/lib/cleis"
wal_enabled = true
snapshot_interval_secs = 300
```

---

## `[cluster]`

Distributed operation. Cleis supports three cluster modes.

| Key | Type | Default | Description |
|---|---|---|---|
| `node_id` | u64 | `0` | Unique node ID. `0` = auto-generate |
| `mode` | string | `"single"` | `"single"`, `"swarm"`, or `"raft"` |
| `default_sync` | string | `"async"` | Default consistency tier: `"async"`, `"strict"`, `"acid"` |
| `peer_nodes` | string[] | `[]` | Peer addresses (e.g., `["10.0.0.2:6390"]`) |
| `sync_bind_address` | string | `"0.0.0.0"` | Bind address for swarm sync listener |
| `sync_port` | u16 | `6390` | Port for swarm sync / Raft consensus |
| `quorum_size` | usize | `0` | Required ACKs for strict/acid tier. `0` = auto (majority) |
| `lock_timeout_ms` | u64 | `500` | Distributed lock timeout (strict tier) |
| `lock_retry_count` | u32 | `3` | Max lock acquisition retries |
| `lock_retry_backoff_ms` | u64 | `50` | Backoff between lock retries |
| `max_concurrent_syncs` | usize | `256` | Max outbound sync operations |
| `max_inbound_syncs` | usize | `256` | Max inbound sync operations |
| `snapshot_batch_size` | usize | `1000` | Entries per batch during bootstrap transfer |
| `peer_transport` | string | `"auto"` | Peer transport: `"auto"`, `"tcp"`, or `"quic"` |
| `swarm_name` | string | `"cleis-swarm"` | Swarm name — all nodes must share the same name |
| `swarm_password` | string | `""` | Swarm password for peer authentication. Empty = disabled |
| `raft_election_timeout_ms` | u64 | `250` | Raft election timeout. Randomized within `[timeout, 2×timeout]` |
| `raft_heartbeat_ms` | u64 | `50` | Raft leader heartbeat interval |

### Cluster Modes

| Mode | Description |
|---|---|
| `single` | Standalone node, no replication (default) |
| `swarm` | Multi-master with configurable consistency tiers |
| `raft` | Raft-based consensus for metadata replication |

### Swarm Consistency Tiers

| Tier | Behavior |
|---|---|
| `async` | Fire-and-forget last-writer-wins. Fastest. Eventual consistency. |
| `strict` | Per-key distributed lock. Linearizable single-key operations. |
| `acid` | Full 2PC. ACID multi-key transactions across the cluster. |

```toml
[cluster]
mode = "swarm"
node_id = 1
default_sync = "strict"
peer_nodes = ["10.0.0.2:6390", "10.0.0.3:6390"]
sync_port = 6390
peer_transport = "auto"
swarm_name = "my-cluster"
swarm_password = "supersecret"
quorum_size = 2
lock_timeout_ms = 500
raft_election_timeout_ms = 250
raft_heartbeat_ms = 50
```

---

## `[logging]`

Structured logging via `tracing`.

| Key | Type | Default | Description |
|---|---|---|---|
| `level` | string | `"info"` | Log level: `"trace"`, `"debug"`, `"info"`, `"warn"`, `"error"` |

```toml
[logging]
level = "info"
```

> **Tip:** Use `RUST_LOG` environment variable for fine-grained per-module control, e.g., `RUST_LOG=cleis_server::dispatch=trace,cleis_server=debug`.

---

## Full Example

```toml
[server]
bind_address = "0.0.0.0"
port = 6380
grpc_port = 6381
admin_port = 6382
max_connections = 10000
session_idle_timeout_secs = 300

[engine]
shard_count = 64
shard_channel_capacity = 4096
execution_mode = "auto"
eviction_policy = "allkeys-lru"
eviction_sample_size = 5
max_key_size_bytes = 1024
max_value_size_bytes = 1048576

[memory]
max_memory_bytes = 8589934592  # 8 GB

[storage]
tiered_storage = true
data_dir = "/var/lib/cleis"
wal_enabled = true
snapshot_interval_secs = 300

[cluster]
mode = "swarm"
node_id = 1
default_sync = "strict"
peer_nodes = ["10.0.0.2:6390", "10.0.0.3:6390"]
sync_port = 6390
swarm_name = "production"
swarm_password = "change-me"

[logging]
level = "info"
```
