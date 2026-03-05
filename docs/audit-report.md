# Cleis Pre-Release Codebase Audit Report

**Date:** 2026-03-02
**Scope:** Full codebase — all 12 crates, workspace config, protos, tests, benchmarks
**Method:** 10 parallel audit agents examining every `.rs` file, `Cargo.toml`, config, and proto definition

---

## Executive Summary

61 issues identified across the entire Cleis codebase. 9 are critical (P0) and must be resolved before any release — they include security holes, data loss paths, and correctness bugs that would cause production failures. 13 are high-priority (P1) involving incomplete features, panics in production code, and missing dependencies. The remaining 37 are medium/low priority quality and polish items.

| Severity | Count | Breakdown |
|----------|-------|-----------|
| **P0 — Critical** | 9 | 2 security, 3 data loss, 2 correctness, 1 parser, 1 recovery |
| **P1 — High** | 15 | Incomplete features, panics in prod, missing deps, config, observability |
| **P2 — Medium** | 16 | God files, concurrency, perf, protocol, memory |
| **P3 — Low** | 21 | Polish, docs, tests, style |

---

## Table of Contents

1. [P0 — Critical Issues](#p0--critical-issues)
2. [P1 — High Priority Issues](#p1--high-priority-issues)
3. [P2 — Medium Priority Issues](#p2--medium-priority-issues)
4. [P3 — Low Priority Issues](#p3--low-priority-issues)
5. [Per-Crate Summary](#per-crate-summary)
6. [Recommendations](#recommendations)

---

## P0 — Critical Issues

These must be fixed before release. They cause data loss, security vulnerabilities, or correctness failures.

---

### P0-1: Write locks not released on `abort()` — Cascading Deadlocks

- **Crate:** `cleis-mvcc`
- **File:** `crates/cleis-mvcc/src/txn_manager.rs` (lines 356-368)
- **Category:** Concurrency / Data Integrity

**Description:**
The `abort()` method clears the transaction's write buffer and marks state as `TxnState::Aborted`, but it **never removes entries from `self.write_locks`** (the `DashMap<u64, TxnId>`). When a transaction times out and is reaped by `reap_expired()`, the locks it acquired during the commit phase are leaked permanently.

**Impact:**
All subsequent transactions attempting to write to the same keys will spin for 100ms (`WRITE_LOCK_TIMEOUT`) and then abort with `TxnError::Deadlock`. This cascades — every transaction touching those keys fails indefinitely until server restart.

**Reproduction scenario:**
1. Transaction T1 begins and calls `commit()`
2. T1 acquires write locks for keys A, B, C (lines 265-293)
3. T1 times out during the commit phase (e.g., slow version chain update)
4. Background reaper calls `abort(T1)` (line 375)
5. `abort()` clears `write_buffer` but does NOT call `self.write_locks.remove()` for keys A, B, C
6. Transaction T2 attempts to write key A — spins 100ms, aborts as deadlock
7. All future transactions on keys A, B, C fail permanently

**Fix:**
Add lock release to `abort()`:
```rust
pub fn abort(&self, txn_id: TxnId) -> Result<(), TxnError> {
    let guard = self.active_txns.pin();
    if let Some(txn_lock) = guard.get(&txn_id.as_u64()) {
        let mut txn = txn_lock.lock();
        txn.state = TxnState::Aborted;
        let buffer_size = Self::total_buffer_size(&txn.write_buffer);
        self.txn_buffer_bytes.fetch_sub(buffer_size as u64, Ordering::Relaxed);
        txn.write_buffer.clear();
    }
    // Release any write locks held by this transaction
    self.write_locks.retain(|_hash, holder| *holder != txn_id);
    self.cleanup_txn(txn_id);
    Ok(())
}
```

---

### P0-2: Swarm writes don't apply locally — Data Loss

- **Crate:** `cleis-cluster`
- **File:** `crates/cleis-cluster/src/swarm.rs` (lines 320, 372)
- **Category:** Cluster / Data Loss

**Description:**
Two critical message handlers contain TODOs instead of actual engine writes:

1. **Line 320** — `SyncWrite` handler: Receives replicated writes from the coordinator but never applies them to the local engine. The write is acknowledged as successful.
2. **Line 372** — `DistCommit` handler: Receives a distributed commit but never applies the committed writes to the local engine.

**Impact:**
In a multi-node cluster, replica nodes acknowledge writes but never store the data. If the coordinator fails, all data on that node is lost. Reads from replicas return stale or missing data.

**Fix:**
Implement the actual engine write calls in both handlers, using the provided `commit_ts` for MVCC versioning.

---

### P0-3: Hardcoded `holder=0` for remote transaction locks — Concurrency Bug

- **Crate:** `cleis-cluster`
- **File:** `crates/cleis-cluster/src/swarm.rs` (lines 357, 380, 386)
- **Category:** Cluster / Concurrency

**Description:**
All remote 2PC lock operations use a hardcoded `holder=0`:
```rust
self.locks.try_lock_multi(&keys, commit_ts, 0)   // line 357
self.locks.release_all(0)                         // line 380
self.locks.release_all(0)                         // line 386
```

**Impact:**
Multiple remote coordinators silently share the same lock holder identity. Coordinator A's locks are released when Coordinator B calls `release_all(0)`. This breaks 2PC isolation entirely — concurrent distributed transactions corrupt each other's state.

**Fix:**
Use the actual coordinator's `NodeId` (available in the message) as the lock holder. The `holder` parameter should identify the transaction coordinator uniquely.

---

### P0-4: Missing per-key ACL checks on multi-key commands — Security Hole

- **Crate:** `cleis-server`
- **File:** `crates/cleis-server/src/dispatch.rs`
- **Category:** Security / Authorization

**Description:**
The main dispatch function checks ACL at the command level (lines 213-239), but multi-key commands bypass per-key authorization:

- `dispatch_mget` (lines 610-634): No per-key ACL check
- `dispatch_mset` (lines 637-677): No per-key ACL check
- `dispatch_txn_exec` (lines 920-1100): No per-key ACL check

**Impact:**
A user with ACL restricted to `public:*` can:
- Issue `MGET ["private:secret", "public:data"]` and read the private key
- Issue `MSET` with entries containing restricted keys
- Use `TXN_EXEC` to read/write any key regardless of namespace restrictions

**Fix:**
Add per-key ACL validation inside each multi-key handler before processing:
```rust
for key in &keys {
    if !acl.check_key_access(user, key, permission) {
        return make_error_response(corr_id, ResponseCode::Forbidden, "access denied");
    }
}
```

---

### P0-5: Plaintext password fallback in auth — Security Hole

- **Crate:** `cleis-server`
- **File:** `crates/cleis-server/src/auth.rs` (lines 100-108)
- **Category:** Security / Authentication

**Description:**
When verifying passwords, if the stored `password_hash` is not valid Argon2id PHC format, the code falls back to **direct plaintext string comparison**:
```rust
Err(_) => {
    tracing::warn!(user = username, "password_hash is not valid PHC format, using plaintext fallback");
    rule.password_hash == password  // PLAINTEXT COMPARISON
}
```

**Impact:**
- Any configuration file with `password_hash = "mypassword"` (plaintext) silently works
- Passwords are stored and compared without hashing
- A test (`test_plaintext_fallback`) normalizes this behavior
- If an attacker gains read access to the config file, all passwords are immediately usable

**Fix:**
Replace the fallback with rejection:
```rust
Err(_) => {
    tracing::error!(user = username, "password_hash is not valid PHC format — rejecting authentication");
    false
}
```

---

### P0-6: QUIC streams never replicate writes — Functional Bug

- **Crate:** `cleis-server`
- **File:** `crates/cleis-server/src/quic.rs` (line 171)
- **Category:** Protocol / Replication

**Description:**
The QUIC stream handler always passes `swarm: None` to the dispatcher:
```rust
let response = super::dispatch::dispatch(&engine, frame, &mut session, None, &dispatch_ctx).await;
```

**Impact:**
All writes received via QUIC bypass replication entirely in clustered mode. Data written through QUIC exists only on the receiving node and is lost if that node fails. TCP writes replicate correctly; QUIC writes silently don't.

**Fix:**
Pass the actual `swarm` reference (same as TCP handler does):
```rust
let response = super::dispatch::dispatch(&engine, frame, &mut session, swarm.as_ref(), &dispatch_ctx).await;
```

---

### P0-7: CQL `expect_ident()` accepts any token type — Parser Bug

- **Crate:** `cleis-cql`
- **File:** `crates/cleis-cql/src/parser.rs` (lines 405-418)
- **Category:** Query Engine / Correctness

**Description:**
The `expect_ident()` function has an `else` branch that always succeeds regardless of token type:
```rust
fn expect_ident(tokens: &[SpannedToken], pos: &mut usize) -> Result<String, CqlError> {
    let tok = peek(tokens, *pos)?;
    if matches!(tok.token, Token::Ident) {
        let name = tok.slice.clone();
        *pos += 1;
        Ok(name)
    } else {
        // Allow keywords as identifiers in name positions
        let name = tok.slice.clone();
        *pos += 1;
        Ok(name)  // ALWAYS SUCCEEDS — even for operators, numbers, parens
    }
}
```

**Impact:**
Nonsensical queries parse without error:
- `CREATE INDEX >= ON ( USING HASH ($.field)` — parses successfully
- `DROP INDEX 42 ON >=` — parses successfully
- Any token is accepted as an identifier, deferring errors to execution time (or worse, producing wrong results)

**Fix:**
Validate that the token is either an `Ident` or a keyword token (which can legitimately be used as identifiers in name positions):
```rust
} else if tok.token.is_keyword() {
    let name = tok.slice.clone();
    *pos += 1;
    Ok(name)
} else {
    Err(CqlError::Parse(format!("expected identifier, got '{}'", tok.slice)))
}
```

---

### P0-8: TTL cascade places keys in slot 0 — Instant Expiry Bug

- **Crate:** `cleis-engine`
- **File:** `crates/cleis-engine/src/ttl.rs` (line 97)
- **Category:** Engine / TTL Correctness

**Description:**
When level-1 keys cascade down to level-0 in the timing wheel, they are unconditionally placed in slot 0:
```rust
// For simplicity in Phase 1, we just expire them now
// TODO: compute exact slot offset in Phase 2
self.level0[0].push(key);
```

**Impact:**
Keys with TTLs in the hours-to-days range cascade from level-1 to level-0 and are immediately expired on the next 1-second tick. A key set with `TTL 7200` (2 hours) may be expired after only a few seconds when the cascade fires.

**Fix:**
Compute the actual remaining time and place the key in the correct level-0 slot:
```rust
let remaining_ms = expires_at.wall_ms().saturating_sub(now_ms);
let slot = ((remaining_ms / 1000) % LEVEL0_SLOTS as u64) as usize;
self.level0[slot].push(key);
```

---

### P0-9: WAL file replay sorts lexicographically — Recovery Corruption

- **Crate:** `cleis-storage`
- **File:** `crates/cleis-storage/src/wal.rs` (line 366)
- **Category:** Storage / Recovery

**Description:**
WAL files are sorted by filename lexicographically before replay:
```rust
wal_files.sort_by_key(|e| e.file_name());
```

File names follow the pattern `wal-{node_id}-{start_seq}.wal`. Lexicographic sorting breaks for multi-digit sequence numbers:
- `wal-1-10.wal` sorts before `wal-1-9.wal` (string "10" < "9")

**Impact:**
After 10+ WAL file rotations, recovery replays entries out of order. Later writes are applied before earlier writes, corrupting the reconstructed state. Keys may have wrong values or be missing entirely after restart.

**Fix:**
Parse the sequence number from the filename and sort numerically:
```rust
wal_files.sort_by_key(|e| {
    let name = e.file_name().to_string_lossy().to_string();
    // Extract sequence number from "wal-{node_id}-{seq}.wal"
    name.split('-').last()
        .and_then(|s| s.strip_suffix(".wal"))
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0)
});
```

---

## P1 — High Priority Issues

These should be fixed before release. They involve incomplete features, panics in production code, and missing dependencies.

---

### P1-1: Transaction commit creates orphaned version chains

- **Crate:** `cleis-engine`
- **File:** `crates/cleis-engine/src/shard.rs` (lines 429-468)
- **Category:** Engine / Transaction Semantics

**Description:**
The `ensure_chain` closure in `handle_txn_commit` creates new `VersionChain` objects for keys not yet in `self.data`, but these chains are never inserted back into the shard's `DashMap`. New keys created during a transaction are not visible to subsequent GET operations until another operation re-creates the chain.

**Impact:**
Transactional INSERT operations (creating new keys) appear to succeed but the keys are not queryable. Data is effectively lost until a non-transactional SET creates the key.

---

### P1-2: No read-set validation in 2PC Prepare

- **Crate:** `cleis-cluster`
- **File:** `crates/cleis-cluster/src/swarm.rs` (line 361)
- **Category:** Cluster / ACID

**Description:**
The `Prepare` handler has a TODO instead of read-set conflict detection:
```rust
// TODO: validate read_set against local MVCC (conflict detection)
```

**Impact:**
Distributed transactions don't detect read-write conflicts. Two concurrent transactions can both read and modify the same key without either being aborted, violating serializable isolation.

---

### P1-3: Gossip incarnation numbers not checked

- **Crate:** `cleis-cluster`
- **File:** `crates/cleis-cluster/src/gossip.rs` (lines 112-135)
- **Category:** Cluster / Membership

**Description:**
`mark_suspect()` and `confirm_dead()` don't validate incarnation numbers. `process_ack()` resets Suspect to Alive but doesn't increment the incarnation counter.

**Impact:**
Stale gossip messages from old incarnations can falsely mark healthy nodes as dead. A node recovering from suspicion can be immediately re-killed by a delayed stale message.

---

### P1-4: QUIC latency estimation doubled

- **Crate:** `cleis-cluster`
- **File:** `crates/cleis-cluster/src/transport_probe.rs` (lines 384-386)
- **Category:** Cluster / Transport Selection

**Description:**
```rust
let median = latencies[latencies.len() / 2];
Some(median + median)  // Comment says "estimated QUIC handshake overhead (~1 extra RTT)"
```

**Impact:**
QUIC latency is reported as 2x the actual median. If TCP median is 50ms and QUIC median is 40ms, QUIC reports as 80ms and is never selected. QUIC transport is effectively disabled.

---

### P1-5: Index updates not integrated into engine writes

- **Crate:** `cleis-engine`
- **File:** `crates/cleis-engine/src/shard.rs`
- **Category:** Engine / Indexing

**Description:**
`IndexRegistry` exists and supports create/drop/lookup, but `handle_set()` and `handle_delete()` never call index update methods. Indexes are created but never populated or maintained.

**Impact:**
`CREATE INDEX` succeeds but the index contains no data. Queries using `WHERE` clauses on indexed fields fall back to sequential scan (see P1-6). Users believe indexing is working but get no performance benefit.

---

### P1-6: IndexScan falls back to sequential scan

- **Crate:** `cleis-cql`
- **File:** `crates/cleis-cql/src/executor.rs` (lines 36-52)
- **Category:** Query Engine / Performance

**Description:**
The `IndexScan` plan node ignores the index entirely:
```rust
PlanNode::IndexScan { ... } => {
    // In a real implementation, this would use the index...
    // For Phase 3, we fall back to SeqScan + filter
    let data = data_source(namespace);
```

**Impact:**
All queries perform sequential scans regardless of available indexes. No performance benefit from index creation.

---

### P1-7: Empty benchmark harness

- **Crate:** `cleis-engine`
- **File:** `crates/cleis-engine/benches/engine_bench.rs`
- **Category:** Testing / Performance

**Description:**
```rust
use criterion::criterion_main;
// Benchmarks will be added as engine is built out
criterion_main!();
```

**Impact:**
`cargo bench -p cleis-engine` produces no output. No performance regression detection. The CLAUDE.md specifies that benchmarks should measure p50/p99.

---

### P1-8: Panics in production cluster code

- **Crate:** `cleis-cluster`
- **File:** `crates/cleis-cluster/src/swarm.rs` (lines 528, 553)
- **Category:** Reliability

**Description:**
```rust
_ => panic!("Expected LockResponse"),
_ => panic!("Expected LockResponse denied"),
```

**Impact:**
An unexpected message type (e.g., from a protocol version mismatch or network corruption) crashes the entire server process instead of returning an error.

**Fix:** Replace with `Err(ClusterError::UnexpectedMessage(...))`.

---

### P1-9: Panics in TLS loading

- **Crate:** `cleis-server`
- **File:** `crates/cleis-server/src/tls.rs` (lines 47, 49, 62)
- **Category:** Reliability

**Description:**
```rust
.unwrap_or_else(|e| panic!("failed to load TLS cert '{}': {}", self.cert_file, e))
```

**Impact:**
Missing or invalid TLS cert/key files crash the server on startup with a panic instead of a clean error message. Inconsistent with the self-signed certificate fallback path.

**Fix:** Return `Result<TlsAcceptor, CleisError>` and let the caller handle the error.

---

### P1-10: Silent config load failure

- **Crate:** `cleis-server`
- **File:** `crates/cleis-server/src/config.rs` (line 337)
- **Category:** Usability

**Description:**
```rust
pub fn load(path: Option<&str>) -> Self {
    if let Some(p) = path
        && let Ok(contents) = std::fs::read_to_string(p)
        && let Ok(config) = toml::from_str(&contents)
    {
        return config;
    }
    ServerConfig::default()
}
```

**Impact:**
If the config file has a typo, is unreadable, or uses wrong TOML syntax, the server silently starts with defaults. Users may run in production with unintended settings (e.g., no authentication, wrong port, no TLS) without any indication.

**Fix:** Return `Result<ServerConfig, ConfigError>` or at minimum log `warn!()` when the file cannot be loaded/parsed.

---

### P1-11: Unused `cleis-storage` dependency in cleis-mvcc

- **Crate:** `cleis-mvcc`
- **File:** `crates/cleis-mvcc/Cargo.toml` (line 8)
- **Category:** Build / Dependencies

**Description:**
`cleis-storage` is declared as a dependency but never imported or used anywhere in the crate source.

**Fix:** Remove the dependency from `Cargo.toml`.

---

### P1-12: Missing `serde_json` dependency in cleis-admin

- **Crate:** `cleis-admin`
- **File:** `crates/cleis-admin/Cargo.toml`
- **Category:** Build / Dependencies

**Description:**
`serde_json::json!` is used in `admin_http.rs` (line 45) but `serde_json` is not declared as a dependency. This compiles only because another crate in the workspace transitively provides it.

**Fix:** Add `serde_json = { workspace = true }` to the `[dependencies]` section.

---

### P1-13: WAL file rotation doesn't sync old file

- **Crate:** `cleis-storage`
- **File:** `crates/cleis-storage/src/wal.rs` (lines 208-225)
- **Category:** Storage / Durability

**Description:**
When the WAL file exceeds `max_file_size`, the old `WalWriter` is replaced with a new one. The old file is implicitly dropped and closed but **not explicitly synced** with `sync_all()` before rotation.

**Impact:**
If the process crashes during rotation, buffered data in the old file may be lost. The new file starts but the tail of the old file is truncated by the OS.

**Fix:** Call `old_writer.file.sync_all()?` before replacing the writer.

---

### P1-14: `TXN_BEGIN` does not check memory pressure

- **Crate:** `cleis-server`
- **File:** `crates/cleis-server/src/dispatch.rs` (lines 706-744)
- **Category:** Resource Management

**Description:**
`dispatch_txn_set` (line 816) and `dispatch_txn_exec` (line 943) both call `check_memory_pressure()` and reject with `ServerBusy` when `max_memory` is exceeded. However, `dispatch_txn_begin()` has **no memory pressure check at all**.

**Impact:**
Under memory pressure, clients can still open new transactions via `TXN_BEGIN`. Each transaction allocates tracking structures (read set, write buffer, lock state). A flood of `TXN_BEGIN` calls can push the server past `max_memory` before any subsequent `TXN_SET` triggers the check, causing OOM or uncontrolled eviction.

**Fix:**
Add `check_memory_pressure()` at the start of `dispatch_txn_begin()`:
```rust
async fn dispatch_txn_begin(...) -> Frame {
    if let Err(frame) = check_memory_pressure(&engine, corr_id) {
        return frame;
    }
    // ... existing logic
}
```

---

### P1-15: Missing `process_cpu_seconds_total` Prometheus metric

- **Crate:** `cleis-admin`
- **File:** `crates/cleis-admin/src/metrics.rs`
- **Category:** Observability

**Description:**
The `/metrics` endpoint exposes a comprehensive set of Prometheus metrics (memory, requests, errors, transactions, connections, uptime), but **`process_cpu_seconds_total`** is not implemented. This is a standard Prometheus metric expected by most monitoring dashboards and alerting rules.

**Impact:**
Operators cannot monitor CPU usage of the Cleis process via Prometheus/Grafana without additional exporters (e.g., node_exporter or process-exporter). CPU saturation goes undetected by the built-in metrics endpoint.

**Fix:**
Add CPU time tracking using `std::time::Instant` elapsed measurements or platform-specific APIs:
```rust
// On Unix: read /proc/self/stat for user+system CPU time
// On all platforms: track cumulative tokio task poll time as an approximation
output.push_str(&format!("process_cpu_seconds_total {:.3}\n", cpu_seconds));
```

---

## P2 — Medium Priority Issues

Quality improvements that should be addressed for production readiness.

---

### P2-1: God file — `dispatch.rs` (1381 lines)

- **File:** `crates/cleis-server/src/dispatch.rs`

Contains CRUD, batch ops, transactions, CQL execution, and admin commands all in one file. Should be split into submodules:
- `dispatch_crud.rs` — GET, SET, DELETE, EXISTS
- `dispatch_batch.rs` — MGET, MSET
- `dispatch_txn.rs` — TXN_BEGIN, TXN_SET, TXN_DELETE, TXN_COMMIT, TXN_ABORT, TXN_EXEC
- `dispatch_cql.rs` — CQL query handling
- `dispatch_admin.rs` — INFO, AUTH, CLUSTER_INFO

---

### P2-2: God file — `shard.rs` (684 lines)

- **File:** `crates/cleis-engine/src/shard.rs`

Mixes data operations, transaction handling, TTL, GC, eviction, and scanning. Consider extracting:
- `shard_txn.rs` — transaction commit/abort handling
- `shard_gc.rs` — garbage collection and eviction

---

### P2-3: God file — `swarm.rs` (620 lines)

- **File:** `crates/cleis-cluster/src/swarm.rs`

Handles 3 consistency tiers, 2PC coordination, lock management, and inbound message dispatch. Could split by tier or coordinator/responder.

---

### P2-4: Busy-spin lock acquisition in MVCC

- **File:** `crates/cleis-mvcc/src/txn_manager.rs` (lines 265-293)

Uses `std::thread::yield_now()` in a tight loop — a blocking call in an async context. No exponential backoff. High CPU waste under contention.

**Recommendation:** Add exponential backoff, or switch to `tokio::task::yield_now()` with `tokio::time::sleep()`.

---

### P2-5: TTL breaks snapshot isolation

- **File:** `crates/cleis-mvcc/src/version.rs` (lines 59-68)

`visible_at()` checks TTL expiry against wall clock (`system_time_ms()`), not against the transaction's snapshot timestamp. Two transactions with the same `read_ts` see different results depending on when they execute.

**Recommendation:** Document this as intentional behavior or switch to comparing against `read_ts.wall_ms()`.

---

### P2-6: Memory tracking undercounts by ~50-100 bytes per version

- **File:** `crates/cleis-engine/src/shard.rs` (line 265)

`mem_delta` calculation doesn't include `Arc<VersionChain>` overhead, `ArcSwap` internal state, or `Arc` reference counting overhead. At millions of keys, eviction triggers too late.

---

### P2-7: `fast_set()` skips all stats tracking

- **File:** `crates/cleis-engine/src/message.rs` (lines 159-186)

No `stats.sets` increment, no memory tracking, no LRU/LFU update, no TTL wheel insertion. When inline writes are enabled, metrics severely underreport actual operations.

---

### P2-8: `find_by_field()` uses O(n) linear scan

- **File:** `crates/cleis-engine/src/index_registry.rs` (lines 69-81)

Iterates all indexes across all collections for each field lookup during query planning. Should maintain a reverse index: `(collection, field_path) -> Vec<IndexName>`.

---

### P2-9: Default quorum requires ALL peers

- **File:** `crates/cleis-cluster/src/swarm.rs` (line 408)

When `quorum_size == 0` (default), any single unreachable peer causes quorum failure. No partition tolerance by default. Should default to majority quorum (`N/2 + 1`).

---

### P2-10: Clippy `approx_constant` errors in CQL tests

- **Files:** `crates/cleis-cql/src/ast.rs` (lines 336-337), `crates/cleis-cql/src/lexer.rs` (line 246)

Hardcoded `3.14` in tests instead of `std::f64::consts::PI`. Blocks compilation if clippy deny is active.

---

### P2-11: Memory pressure checked only every 1000 commands

- **File:** `crates/cleis-server/src/dispatch.rs` (lines 322-325)

```rust
if ctx.metrics.commands_total.load(...) % 1000 == 0 {
    engine.memory_mgr.check_pressure();
}
```

During write bursts, memory limit can be significantly exceeded before the check triggers.

---

### P2-12: TXN flag silently ignored if payload too short

- **File:** `crates/cleis-codec/src/frame.rs` (lines 206-212)

If TXN flag is set but payload is < 8 bytes, `txn_id` silently becomes `None` instead of returning `CodecError`. Clients sending malformed TXN frames get no error feedback.

---

### P2-13: Version chain prune rebuilds entire chain

- **File:** `crates/cleis-mvcc/src/version.rs` (lines 99-142)

`prune()` loads all versions into a `Vec`, clones all `Arc` pointers, rebuilds new `Version` objects, and swaps the head. This is O(n) allocation even when only pruning the tail.

---

### P2-14: GC task has no shutdown signal

- **File:** `crates/cleis-mvcc/src/gc.rs` (lines 66-79)

`run()` loops forever with no mechanism for graceful shutdown. Should accept a `tokio::sync::watch::Receiver<bool>` or `CancellationToken`.

---

### P2-15: ResponseCode Display uses Debug format

- **File:** `crates/cleis-codec/src/command.rs` (lines 159-162)

Uses `{:?}` (Debug) instead of a `name()` method like `Command::Display` does. Inconsistent formatting in error messages and logs.

---

### P2-16: `cleis-benchmark` doesn't use workspace dependencies

- **File:** `crates/cleis-benchmark/Cargo.toml`

Specifies inline dependency versions instead of `workspace = true`. Also introduces `rustls-pki-types` and `webpki-roots` which are not declared in workspace-level `[workspace.dependencies]`.

---

## P3 — Low Priority Issues

Polish items for code quality. Not blocking but should be cleaned up.

---

| # | Issue | File | Lines | Category |
|---|-------|------|-------|----------|
| P3-1 | Unnecessary `.to_owned()` calls | `cleis-core/src/key.rs` | 66-67, 72 | Code Quality |
| P3-2 | Broken doc link to `MemoryManager` | `cleis-core/src/value.rs` | 76 | Documentation |
| P3-3 | Missing `Display` impl on `StreamEntry` | `cleis-core/src/value.rs` | 185-191 | API Completeness |
| P3-4 | `OFFSET_RESERVED` dead code constant | `cleis-codec/src/frame.rs` | 32-33 | Dead Code |
| P3-5 | Missing tests for STREAM/LAST/SYNC_ACK flags | `cleis-codec/src/frame.rs` | — | Test Coverage |
| P3-6 | `Command`/`ResponseCode` asymmetric error types | `cleis-codec/src/command.rs` | — | API Design |
| P3-7 | Redundant `drop()` call in `fast_set()` | `cleis-engine/src/message.rs` | 174 | Code Quality |
| P3-8 | Unused `_stats` variable | `cleis-engine/src/shard.rs` | 424 | Dead Code |
| P3-9 | 7 `panic!()` calls in parser tests | `cleis-cql/src/parser.rs` | 480-559 | Test Quality |
| P3-10 | `#[allow(dead_code)]` on `node_id` field | `cleis-cluster/src/replication.rs` | 47 | Dead Code |
| P3-11 | Hasher named `A_HASH` (unclear name) | `cleis-mvcc/src/txn_manager.rs` | 200 | Naming |
| P3-12 | No proptest for MVCC invariants | `cleis-mvcc/` | — | Test Coverage |
| P3-13 | No proptest for codec roundtrips | `cleis-codec/` | — | Test Coverage |
| P3-14 | Missing Transaction struct field docs | `cleis-mvcc/src/transaction.rs` | 23-41 | Documentation |
| P3-15 | `total_lag()` mixes unrelated shard lags | `cleis-cluster/src/replication.rs` | 120 | Metrics Design |
| P3-16 | Test uses debug string comparison | `cleis-cluster/src/sync_proto.rs` | 191-196 | Test Quality |
| P3-17 | Negative array index not validated in CQL | `cleis-cql/src/parser.rs` | 320 | Input Validation |
| P3-18 | Self-signed TLS cert generated silently | `cleis-server/src/tls.rs` | 40-41 | Security Posture |
| P3-19 | No session timeout enforcement | `cleis-server/src/lib.rs` | — | Security Posture |
| P3-20 | No per-connection transaction limit | `cleis-server/src/lib.rs` | — | Resource Limits |
| P3-21 | Build artifacts in git (benchmark drivers) | `tests/benchmarks/drivers/*/` | — | Repository Hygiene |

---

## Per-Crate Summary

| Crate | P0 | P1 | P2 | P3 | Verdict |
|-------|----|----|----|----|---------|
| `cleis-core` | 0 | 0 | 0 | 3 | Excellent — very clean |
| `cleis-codec` | 0 | 0 | 2 | 4 | Good — minor polish needed |
| `cleis-mvcc` | 1 | 0 | 4 | 3 | Needs work — critical lock bug |
| `cleis-storage` | 1 | 1 | 0 | 0 | Solid — WAL sort bug critical |
| `cleis-engine` | 1 | 2 | 3 | 2 | Needs work — TTL + index gaps |
| `cleis-cql` | 1 | 1 | 1 | 3 | Needs work — parser bug |
| `cleis-raft` | 0 | 0 | 0 | 0 | Minimal — Phase 4 placeholder |
| `cleis-cluster` | 2 | 3 | 1 | 2 | Highest risk — data loss paths |
| `cleis-server` | 2 | 3 | 2 | 3 | Security fixes required |
| `cleis-admin` | 0 | 2 | 0 | 0 | Missing dependency + metric gap |
| `cleis-proto` | 0 | 0 | 0 | 0 | Clean |
| `cleis-cli` | 0 | 0 | 0 | 0 | Clean |
| Workspace/Config | 0 | 0 | 1 | 1 | Minor dep issues |

---

## Recommendations

### Immediate Actions (Before Release)
1. Fix all 9 P0 issues — these are ship-blockers
2. Fix P1 security/reliability items (P1-8, P1-9, P1-10)
3. Run `cargo clippy --workspace` and fix all warnings
4. Run `cargo fmt --all` to ensure consistent formatting

### Short-Term (Release Hardening)
1. Add per-key ACL tests to integration test suite
2. Add WAL corruption injection tests
3. Add file rotation stress tests
4. Implement criterion benchmarks for critical paths (GET, SET, SELECT p50/p99)
5. Add proptest for MVCC invariants and codec roundtrips (per CLAUDE.md requirements)

### Medium-Term (Quality)
1. Split god files (dispatch.rs, shard.rs, swarm.rs) into focused modules
2. Implement proper index update integration in engine writes
3. Replace busy-spin lock acquisition with async-safe mechanism
4. Add graceful shutdown to GC task
5. Implement session timeouts and per-connection resource limits

### Long-Term (Architecture)
1. Complete Phase 4 (Raft integration) with proper openraft FSM
2. Implement distributed write application in swarm handlers
3. Add FULLTEXT index type (mentioned in spec but not implemented)
4. Add missing CQL statements (BEGIN/COMMIT/ROLLBACK/SUBSCRIBE/UNSUBSCRIBE)
5. Implement proper transport probing with correct latency estimation
