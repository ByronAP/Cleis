# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

**Cleis** — a high-performance in-memory key-value store built in Rust. Not Redis-compatible. Three pillars:
1. Thread-per-core engine with 1024 shards, each owned by one tokio worker thread
2. True MVCC snapshot-isolation transactions with HLC-timestamped version chains
3. Native CQL query engine with secondary indexes, time-travel reads, and live subscriptions

Full architecture specification: `docs/architecture.md`

## Build Commands

```bash
cargo build --workspace                    # build all crates
cargo build --workspace --release          # release build (native CPU opts via .cargo/config.toml)
cargo test --workspace                     # all tests
cargo test -p cleis-mvcc                   # single crate
cargo test -p cleis-mvcc test_write_conflict  # single test function
cargo bench -p cleis-engine                # criterion benchmarks
cargo clippy --workspace                   # lints
cargo fmt --all                            # format
cargo run -p cleis-server -- --config config/cleis.toml.example
cargo run -p cleis-cli                     # interactive REPL
cargo fuzz run frame_decoder               # fuzz CleisBin decoder (needs cargo-fuzz)
```

## Workspace Layout (Dependency Layers)

```
Layer 0 (no internal deps):  cleis-core  cleis-codec  cleis-proto
Layer 1:                      cleis-storage  cleis-mvcc
Layer 2:                      cleis-engine  cleis-cql  cleis-raft
Layer 3:                      cleis-cluster
Layer 4:                      cleis-server  cleis-admin
Layer 5:                      cleis-cli
```

Lower layers must never depend on higher layers. Shared dependency versions in `[workspace.dependencies]`.

## Key Crates

| Crate | Owns |
|---|---|
| `cleis-core` | `HLCTimestamp`, `TxnId`, `ShardId`, `NodeId`, `Key`, `Value`, `TtlPolicy`, all error enums (`CleisError`, `TxnError`, `StorageError`, `CodecError`, `CqlError`, `ClusterError`, `AuthError`) |
| `cleis-codec` | `Frame`, `FrameFlags`, `FrameCodec` (tokio_util Encoder/Decoder), command/response code enums, 20-byte header format |
| `cleis-mvcc` | `Version`, `VersionChain` (ArcSwap head), `WriteIntent`, `Transaction`, `TransactionManager`, `GarbageCollector` |
| `cleis-storage` | `StorageBackend` trait, `WalEntry`, `WalOp`, `SnapshotData`, `InMemoryBackend`, `WalBackend`, `RocksDbBackend` |
| `cleis-engine` | `Shard`, `ShardMessage`, `ShardHandle`, `ShardMap` (consistent hash ring, ArcSwap), `ShardStats`, `TimingWheel`, `IndexRegistry`, `MemoryManager`, `EvictionPolicy` |
| `cleis-cql` | logos lexer, winnow parser, AST, `SemanticAnalyzer`, `QueryPlanner`, `QueryExecutor`, `PlanNode` enum, `SecondaryIndex` trait, `HashIndex`, `BTreeIndex`, `FullTextIndex`, `LiveQuery` |
| `cleis-raft` | `ClusterStateMachine`, `ClusterLogEntry` (NodeJoin/Leave/ShardMapUpdate/ConfigUpdate), openraft FSM |
| `cleis-cluster` | `SwimGossip`, consistent hash ring, rebalancer, `NodeInfo`, `NodeState` |
| `cleis-server` | TCP/TLS listener, gRPC (tonic), `Session`, `CommandDispatcher`, `AclConfig`/`AclRule` |
| `cleis-admin` | Admin gRPC, Prometheus `/metrics`, OTEL exporter, embedded Svelte dashboard |

## Architecture Invariants

- **Shards never cross threads.** Each shard runs on exactly one tokio worker. Cross-shard ops use bounded `mpsc` channels (capacity 8192). When channel is full, client gets `ServerBusy` after 5s timeout.
- **MVCC reads are zero-lock.** `VersionChain` head is `ArcSwap<Version>` — readers load atomically, no mutex. Writers acquire per-key write locks only at commit time (via `DashMap<u64, TxnId>` keyed by hash).
- **ShardMap is ArcSwap.** Never mutex the shard map. Rebalancing swaps `Arc<ShardMap>` atomically.
- **Raft is metadata-only.** Data writes never go through Raft. Only shard map, node membership, and config use Raft consensus.
- **StorageBackend is a trait.** `InMemoryBackend` (tests), `WalBackend` (default), `RocksDbBackend` (`--features rocksdb`). Never hardcode storage in engine code.
- **Both protocols share one dispatcher.** CleisBin (TCP) and gRPC both route through `CommandDispatcher` — identical behavior regardless of wire format.
- **Live queries never block writes.** If a LiveQuery's push channel is full, the event is dropped and a counter incremented.
- **Transaction timeout: 30s default.** Background reaper aborts expired transactions every 1s.
- **Commit uses global lock ordering.** Keys sorted by `routing_key()` before acquiring write locks to prevent deadlocks.

## Wire Protocol (CleisBin)

20-byte fixed header: `[magic:2=0xC1E1][ver:1][flags:1][corr_id:8][cmd:2][reserved:2][payload_len:4]`

Flags: STREAM=0x01, COMPRESS=0x02, TXN=0x04, LAST=0x08. Payload is MessagePack.

## CQL Quick Reference

```sql
GET "key"
SET "key" <value> [TTL <seconds>] [IF NOT EXISTS]
DELETE "key"
SELECT <fields> FROM <collection> WHERE <pred> [ORDER BY <f> ASC|DESC] [LIMIT n] [AS OF TIMESTAMP <ts>]
SUBSCRIBE TO <collection> WHERE <pred> YIELD INSERT|UPDATE|DELETE|ALL
UNSUBSCRIBE <id>
BEGIN TRANSACTION ... COMMIT | ROLLBACK
CREATE INDEX <name> ON <collection> USING HASH|BTREE|FULLTEXT (<field_path>)
DROP INDEX <name> ON <collection>
```

Field paths: `$.field.nested[0]`. Collections map to `Key.namespace`.

## Config File

See `config/cleis.toml.example`. Key sections: `[server]`, `[engine]`, `[memory]`, `[storage]`, `[tls]`, `[auth]`, `[cluster]`, `[logging]`, `[metrics]`.

## Testing Conventions

- `proptest` required for all codec round-trips and MVCC invariants
- `cargo-fuzz` on CleisBin decoder and CQL parser
- Integration tests in `tests/integration/` use real server instances
- Benchmarks in `benches/` use `criterion` — always measure p50/p99
- Test with `--features rocksdb` to cover the RocksDB backend
