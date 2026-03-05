<p align="center">
  <img src="assets/promo-header.jpg" alt="Cleis" width="100%">
</p>

<p align="center">
  <strong>A high-performance in-memory key-value store built in Rust.</strong>
</p>

<p align="center">
  <a href="https://github.com/byronap/cleis/actions/workflows/ci.yml"><img src="https://github.com/byronap/cleis/actions/workflows/ci.yml/badge.svg" alt="CI"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-blue.svg" alt="License: MIT"></a>
  <img src="https://img.shields.io/badge/rust-1.85%2B-orange.svg" alt="Rust 1.85+">
  <img src="https://img.shields.io/badge/status-pre--release-yellow.svg" alt="Status: Pre-release">
</p>

---

## Key Features

- **Thread-per-core engine** with 1024 shards, each owned by one tokio worker thread
- **True MVCC transactions** with snapshot isolation, HLC-timestamped version chains, and zero-lock reads
- **Native CQL query engine** with secondary indexes (Hash, BTree, FullText), time-travel reads, and live subscriptions
- **Custom binary protocol** (CleisBin over TCP/TLS/QUIC) with MessagePack payloads and optional LZ4 compression
- **Pluggable storage**: in-memory (testing), WAL + snapshots (default), RocksDB (optional)
- **Cluster mode**: Raft consensus for metadata, SWIM gossip for failure detection, consistent hash ring for shard routing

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
docker compose up -d

# Run a 6-node cluster (ACID sync mode)
docker compose -f docker/docker-compose.swarm.acid.yml up -d
```

## CQL Query Language

```sql
GET "user:1001"
SET "user:1001" {"name": "Alice", "age": 30} TTL 3600
DELETE "user:1001"

SELECT $.name, $.age FROM users WHERE $.age > 25 ORDER BY $.name ASC LIMIT 10
SELECT * FROM users AS OF TIMESTAMP 1700000000000

CREATE INDEX idx_age ON users USING BTREE ($.age)
DROP INDEX idx_age ON users

BEGIN TRANSACTION
  SET "account:A" {"balance": 900}
  SET "account:B" {"balance": 1100}
COMMIT

SUBSCRIBE TO orders WHERE $.status = "pending" YIELD INSERT|UPDATE
```

## Architecture

```
Layer 0 (no internal deps):  cleis-core  cleis-codec  cleis-proto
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
[magic:2=0xC1E1][ver:1][flags:1][corr_id:8][cmd:2][reserved:2][payload_len:4]
```

Payload is MessagePack-encoded. Optional LZ4 compression via the COMPRESS flag.

See [docs/protocol-guide.md](docs/protocol-guide.md) for details.

## Configuration

See [docs/config-guide.md](docs/config-guide.md) and `config/cleis.toml.example`.

## Client Libraries

Official client libraries for Cleis are available in the following languages:

| Language | Transport | Status |
|----------|-----------|--------|
| Rust | CleisBin (native) | ✅ Available |
| Go | CleisBin | ✅ Available |
| Python | CleisBin | ✅ Available |
| TypeScript | CleisBin | ✅ Available |
| C# / .NET | CleisBin | ✅ Available |
| Java | CleisBin | ✅ Available |

> Client libraries are maintained in a separate repository and will be published soon.

## Development

```bash
cargo test --workspace          # run all tests
cargo clippy --workspace        # lints
cargo fmt --all                 # format
cargo bench -p cleis-engine     # benchmarks
```

See [CONTRIBUTING.md](CONTRIBUTING.md) for development guidelines.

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
