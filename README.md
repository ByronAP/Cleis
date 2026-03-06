<p align="center">
  <img src="assets/promo-header.jpg" alt="Cleis" width="100%">
</p>

<p align="center">
  <strong>A high-performance in-memory key-value store built in Rust.</strong>
</p>

<p align="center">
  <a href="https://github.com/byronap/cleis/actions/workflows/ci.yml"><img src="https://github.com/byronap/cleis/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="https://app.fossa.com/projects/git%2Bgithub.com%2FByronAP%2FCleis?ref=badge_shield"><img src="https://app.fossa.com/api/projects/git%2Bgithub.com%2FByronAP%2FCleis.svg?type=shield" alt="FOSSA Status"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="License: MIT"></a>
  <img src="https://img.shields.io/badge/rust-1.85%2B-orange.svg" alt="Rust 1.85+">
  <img src="https://img.shields.io/badge/status-pre--release-yellow.svg" alt="Status: Pre-release">
</p>

---

## Key Features

- **Sharded engine** with configurable shard count (default: 64), auto-tuned execution modes (inline or channeled), and container-aware thread detection
- **True MVCC transactions** with snapshot isolation, versioned keys, and write-write conflict detection
- **Native CQL query engine** with secondary indexes (Hash, BTree, FullText), field paths, time-travel reads (`AS OF TIMESTAMP`), and live subscriptions
- **Custom binary protocol** (CleisBin over TCP/TLS and QUIC) with MessagePack payloads and optional LZ4 compression
- **Tiered storage**: in-memory primary + WAL with periodic snapshots + sled-backed cold storage for evicted keys
- **Configurable eviction**: allkeys-lru (default), allkeys-lfu, volatile-ttl, noeviction
- **Cluster mode**: Raft consensus for metadata, SWIM gossip for failure detection, multi-master swarm replication with async / strict / acid sync tiers
- **Admin dashboard** with embedded web UI, Prometheus metrics, slow log, and live stats API
- **TLS by default** with mTLS support, QUIC transport, and swarm peer authentication

## Quick Start

### Prerequisites

- Rust 1.85+ (install via [rustup](https://rustup.rs/))

### Build

```bash
cargo build --workspace
```

### Run

```bash
# Start a single-node server with example config
cargo run -p cleis-server -- --config config/cleis.toml.example

# Connect with the CLI
cargo run -p cleis-cli
```

### Docker

```bash
# Build and run a single node
docker compose -f docker/docker-compose.yml up --build

# Run a 6-node cluster (ACID sync mode)
docker compose -f docker/docker-compose.swarm.acid.yml up --build
```

Three Dockerfile variants are provided:

| Variant | Base | Size | Use Case |
|---------|------|------|----------|
| `Dockerfile` | Debian slim | ~80 MB | Backward compatibility |
| `Dockerfile.slim` | Scratch | ~10–15 MB | Production (recommended) |
| `Dockerfile.debug` | Alpine | ~15–20 MB | Debugging (includes shell + curl) |

Build all variants at once with `docker buildx bake`.

Additional compose files are available in `docker/`:

- `docker-compose.standalone.yml` — Standalone node with Redis for A/B benchmarking
- `docker-compose.stress.yml` — Stress testing with memory limits
- `docker-compose.swarm.async.yml` — 6-node cluster, async replication
- `docker-compose.swarm.strict.yml` — 6-node cluster, strict consistency
- `docker-compose.swarm.acid.yml` — 6-node cluster, full ACID

## CQL Query Language

CQL is a SQL-like query language for data operations:

```sql
GET 'user:1001'
SET 'user:1001' 'Alice' TTL 3600
SET 'user:1002' 42 IF NOT EXISTS
DELETE 'user:1001'
DELETE FROM users WHERE $.active = FALSE

SELECT $.name, $.age FROM users WHERE $.age > 25 ORDER BY $.name ASC LIMIT 10
SELECT * FROM users WHERE $.status IN ('active', 'pending')
SELECT * FROM users WHERE $.age BETWEEN 18 AND 65
SELECT * FROM users WHERE $.bio CONTAINS 'engineer'
SELECT * FROM events AS OF TIMESTAMP 1700000000000

CREATE INDEX idx_age ON users USING BTREE ($.age)
CREATE INDEX idx_name ON users USING HASH ($.name)
CREATE INDEX idx_bio ON users USING FULLTEXT ($.bio)
DROP INDEX idx_age ON users
```

Transactions and live subscriptions are handled at the wire protocol level via dedicated commands (`TxnBegin`, `TxnCommit`, `TxnAbort`, `Subscribe`, `Unsubscribe`), not through CQL syntax.

## Architecture

```
Layer 0 (no internal deps):  cleis-core  cleis-codec
Layer 1:                      cleis-storage  cleis-mvcc
Layer 2:                      cleis-engine  cleis-cql  cleis-raft
Layer 3:                      cleis-cluster
Layer 4:                      cleis-server  cleis-admin
Layer 5:                      cleis-cli  cleis-benchmark
```

See [docs/architecture.md](docs/architecture.md) for the complete specification.

## Wire Protocol (CleisBin)

20-byte fixed header over TCP or QUIC:

```
Offset  Size  Field
──────  ────  ─────────────────────
 0      2     Magic (0xC1E1 LE)
 2      1     Protocol version
 3      1     Flags (STREAM|COMPRESS|TXN|LAST|SYNC_ACK)
 4      8     Correlation ID (LE)
12      2     Command/Response code (LE)
14      2     Reserved (0x0000)
16      4     Payload length (LE)
20      N     Payload (MessagePack, optionally LZ4-compressed)
```

**Flags**: `STREAM` (0x01) — streaming sequence, `COMPRESS` (0x02) — LZ4 payload, `TXN` (0x04) — 8-byte TxnId prepended to payload, `LAST` (0x08) — final frame in stream, `SYNC_ACK` (0x10) — request synchronous replication ack.

See [docs/protocol-guide.md](docs/protocol-guide.md) for details.

## Network Ports

| Port | Protocol | Purpose |
|------|----------|---------|
| 6380 | TCP+UDP | CleisBin wire protocol (TCP) and QUIC transport (UDP) |
| 6381 | TCP | gRPC (admin and cluster-internal RPCs only) |
| 6382 | TCP | Admin HTTP — dashboard, Prometheus `/metrics`, stats API |
| 6390 | TCP | Swarm sync and Raft consensus (cluster mode only) |

> **Note:** gRPC on port 6381 is used exclusively for admin monitoring and internal cluster communication (Raft, shard migration). Client data operations use the CleisBin protocol on port 6380 (TCP or QUIC).

## Configuration

See [docs/config-guide.md](docs/config-guide.md) and [`config/cleis.toml.example`](config/cleis.toml.example) for the full configuration reference.

Key configuration sections: `[server]` (ports, TLS, connections), `[engine]` (shards, execution mode, eviction, key/value limits), `[memory]` (max memory), `[storage]` (WAL, snapshots, cold storage), `[cluster]` (mode, sync tier, Raft, swarm auth), `[logging]` (level).

## Client Libraries

Official client SDKs for Cleis:

| Language | Transport | Location |
|----------|-----------|----------|
| Rust | CleisBin (native) | `clients/rust/` |
| Go | CleisBin | `clients/go/` |
| Python | CleisBin | `clients/python/` |
| TypeScript | CleisBin | `clients/typescript/` |
| C# / .NET | CleisBin | `clients/dotnet/` |
| Java | CleisBin | `clients/java/` |

## Development

```bash
cargo test --workspace          # run all tests
cargo clippy --workspace        # lints
cargo fmt --all                 # format
cargo bench -p cleis-benchmark  # benchmarks
```

Additional test suites:

- `tests/conformance/` — Protocol conformance tests
- `tests/stress/` — Stress and load tests
- `fuzz/` — Fuzz targets for protocol and codec layers

See [CONTRIBUTING.md](CONTRIBUTING.md) for development guidelines.

## Deployment

- **Kubernetes**: A Helm chart is available at `deploy/helm/cleis/`.
- **Docker Buildx**: Multi-arch builds via `docker-bake.hcl` (amd64, arm64).

## Documentation

- [Architecture Specification](docs/architecture.md)
- [Configuration Guide](docs/config-guide.md)
- [Protocol Guide](docs/protocol-guide.md)
- [User Guide](docs/user-guide.md)

## Security

See [SECURITY.md](SECURITY.md) for our security policy and responsible disclosure process.

## License

Licensed under the [MIT License](LICENSE).

Copyright (c) 2026 ByronAP
