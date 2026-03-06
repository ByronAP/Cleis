# Cleis Maintainability Guide

This guide identifies concrete maintainability issues in the codebase and prescribes fixes. It is based on a full audit of all 90 `.rs` files across 13 crates.

---

## 1. File Size Limits

**Rule: No `.rs` file should exceed 1200 lines. Files over 800 lines should be reviewed for split opportunities.**

Rust files naturally run longer than in most languages — `impl` blocks, pattern matching, and type definitions all add lines without adding complexity. Parsers, protocol codecs, and state machines routinely hit 600-800 lines and that's normal. The thresholds reflect this:

- **800 lines** — review trigger: ask "can this be split cleanly?"
- **1200 lines** — hard limit: must be split, no exceptions

### Current Violations

| File | Lines | Action |
|------|-------|--------|
| `cleis-server/src/lib.rs` | ~~1224~~ 1073 | **Fixed.** Extracted `connection.rs` (206 lines) and `shutdown.rs` (47 lines), refactored `run()` into helper functions |

### Files Approaching the Review Threshold

These are not violations, but worth monitoring as they grow:

| File | Lines | Notes |
|------|-------|-------|
| `cleis-admin/src/metrics.rs` | 781 | Consider splitting if it grows past 800 |
| `cleis-engine/src/memory.rs` | 714 | Acceptable; memory detection + eviction are cohesive |
| `cleis-raft/src/raft_node.rs` | 712 | Acceptable; Raft state machine is inherently complex |
| `cleis-mvcc/src/txn_manager.rs` | 671 | Acceptable; transaction lifecycle is cohesive |
| `cleis-cql/src/parser.rs` | 638 | Normal for a recursive-descent parser |
| `cleis-engine/src/engine.rs` | 620 | Acceptable; orchestrator with background tasks |
| `cleis-server/src/dispatch/txn.rs` | 616 | Acceptable; split only if it grows past 800 |

### How to Split a Large File

1. Identify logical groups of functions/impls within the file
2. Create a directory with the same name as the file (e.g., `memory.rs` -> `memory/mod.rs`)
3. Move each group into its own submodule
4. Re-export public items from `mod.rs` to preserve the external API
5. Run `cargo test -p <crate>` to confirm nothing broke

---

## 2. Struct Size Limits

**Rule: Structs should have at most 8 fields. Larger structs must group related fields into sub-structs.**

### Current Violation

**`MetricsRegistry`** in `cleis-admin/src/metrics.rs` has **18+ fields** (all atomic counters).

**Fix:** Group related counters into domain-specific sub-structs:

```rust
// BEFORE (18 flat fields)
pub struct MetricsRegistry {
    pub commands_total: AtomicU64,
    pub connections_total: AtomicU64,
    pub connections_active: AtomicU64,
    pub bytes_received: AtomicU64,
    pub bytes_sent: AtomicU64,
    pub txn_begins: AtomicU64,
    pub txn_commits: AtomicU64,
    pub txn_aborts: AtomicU64,
    pub txn_conflicts: AtomicU64,
    // ... 9 more fields
}

// AFTER (grouped by domain)
pub struct ConnectionMetrics {
    pub total: AtomicU64,
    pub active: AtomicU64,
    pub bytes_received: AtomicU64,
    pub bytes_sent: AtomicU64,
}

pub struct TransactionMetrics {
    pub begins: AtomicU64,
    pub commits: AtomicU64,
    pub aborts: AtomicU64,
    pub conflicts: AtomicU64,
}

pub struct DiskMetrics {
    pub reads: AtomicU64,
    pub writes: AtomicU64,
    pub evictions: AtomicU64,
}

pub struct MetricsRegistry {
    pub commands: CommandMetrics,
    pub connections: ConnectionMetrics,
    pub txn: TransactionMetrics,
    pub disk: DiskMetrics,
    pub slow_log: Mutex<VecDeque<SlowLogEntry>>,
    pub latency: Mutex<LatencyHistogram>,
    pub ops_rate: OpsRateTracker,
    pub start_time: Instant,
}
```

**Benefits:** Easier to pass subsets of metrics to functions, clearer ownership, better discoverability.

---

## 3. Magic Numbers

**Rule: Every numeric literal must either be self-evident (0, 1, `true`/`false`) or be a named constant with a comment explaining _why_ that value was chosen.**

### Current Issues

#### Issue 3.1 -- Unnamed overhead estimate

**File:** `cleis-server/src/dispatch/txn.rs`, line 144

```rust
// BAD: What does 128 represent?
let estimated_bytes = req.value.len() as u64 + 128;

// GOOD: Named constant with rationale
/// Per-key storage overhead: Arc (8) + ArcSwap (8) + VersionEntry (64)
/// + HashMap bucket (32) + alignment padding (16) = 128 bytes.
const PER_KEY_STORAGE_OVERHEAD: u64 = 128;
let estimated_bytes = req.value.len() as u64 + PER_KEY_STORAGE_OVERHEAD;
```

#### Issue 3.2 -- Memory pressure reservation

**File:** `cleis-server/src/dispatch/txn.rs`, line 19

```rust
// CURRENT: Comment exists but constant is inline
if let Some(err) = check_memory_pressure(engine, corr_id, 1024).await {

// BETTER: Extract to named constant
/// Minimum reservation for TXN_BEGIN: covers transaction state, read/write
/// set allocations, and correlation tracking overhead.
const TXN_STATE_RESERVATION_BYTES: u64 = 1024;
if let Some(err) = check_memory_pressure(engine, corr_id, TXN_STATE_RESERVATION_BYTES).await {
```

### How to Fix Magic Numbers

1. Search for bare numeric literals: `rg '\b\d{2,}\b' --type rust`
2. For each hit, ask: "Would a new contributor understand _why_ this value?"
3. If no, extract to a `const` with a doc comment explaining the derivation
4. Place the constant near its usage (module-level, not a separate constants file)

---

## 4. Function Length

**Rule: Functions should not exceed 50 lines of logic (excluding blank lines and comments). Extract helper functions for distinct sub-tasks.**

### Patterns to Apply

#### Pattern: Extract validation into a helper

```rust
// BEFORE: 80-line handler mixing validation and business logic
async fn dispatch_set(ctx: &DispatchContext, req: SetRequest) -> Response {
    // 20 lines of validation...
    // 60 lines of business logic...
}

// AFTER: Validation separated
fn validate_set_request(req: &SetRequest) -> Result<(), ClError> {
    // 20 lines of validation
}

async fn dispatch_set(ctx: &DispatchContext, req: SetRequest) -> Response {
    validate_set_request(&req)?;
    // 60 lines of business logic (still long -- consider further splitting)
}
```

#### Pattern: Extract sub-steps in orchestration functions

For `cleis-server/src/lib.rs::run()` (~300 lines):

```rust
// BEFORE: One massive run() function
pub async fn run(config: Config) -> Result<()> {
    // 50 lines: engine setup
    // 50 lines: TCP listener
    // 50 lines: gRPC setup
    // 50 lines: QUIC setup
    // 50 lines: admin HTTP
    // 50 lines: signal handling and shutdown
}

// AFTER: Orchestrator delegates to focused functions
pub async fn run(config: Config) -> Result<()> {
    let engine = init_engine(&config).await?;
    let tcp_handle = spawn_tcp_listener(&config, &engine).await?;
    let grpc_handle = spawn_grpc_server(&config, &engine).await?;
    let quic_handle = spawn_quic_listener(&config, &engine).await?;
    let admin_handle = spawn_admin_server(&config, &engine).await?;
    await_shutdown(vec![tcp_handle, grpc_handle, quic_handle, admin_handle]).await
}
```

---

## 5. Comments Policy

**Rule: Comments must provide _why_, not _what_. Every constant, non-obvious algorithm, and workaround must have a comment.**

### What Needs Comments

| Situation | Required Comment |
|-----------|-----------------|
| Named constants with non-obvious values | Why this value? How was it derived? |
| Workarounds for library bugs | Link to the upstream issue |
| Performance-sensitive code paths | Why this approach over the simpler alternative |
| Unsafe blocks | Why this is sound (invariants maintained) |
| `#[allow(clippy::...)]` | Why the lint is suppressed |
| Complex match/if-let chains | What the overall branching intent is |
| TOCTOU or race condition mitigations | What the race is and how it's prevented |

### What Does NOT Need Comments

- Self-explanatory code (`let count = items.len()`)
- Rust idioms (`impl From<X> for Y`)
- Test functions (the test name should be the documentation)
- Re-exports and simple type aliases

### Cross-References

When referencing external specifications, always include enough context:

```rust
// BAD: Reader must leave the codebase to understand
// Per the Raft paper, section 5.

// GOOD: Self-contained explanation with reference for deeper reading
// A leader must not commit entries from previous terms by counting replicas
// (Raft paper, Figure 8 scenario). Instead, it commits them indirectly when
// a current-term entry is committed. See Ongaro & Ousterhout 2014, section 5.4.2.
```

---

## 6. Naming Conventions

The codebase is already strong here. Maintain these standards:

| Pattern | Example | Anti-Pattern |
|---------|---------|-------------|
| Full words for variables | `commit_ts`, `shard_map` | `ct`, `sm` |
| Action verbs for functions | `try_reserve()`, `validate_read_set()` | `check()`, `do_it()` |
| Domain abbreviations only when universal | `txn`, `ts`, `ops`, `msg` | `vch` (version chain), `gc_ep` |
| Boolean variables as questions | `is_leader`, `has_quorum` | `leader`, `quorum` |

---

## 7. Impl Block Size

**Rule: An `impl` block should not exceed 10 methods. Split into trait impls, extension traits, or submodule impls.**

If a struct has 15+ methods, group them:

```rust
// In main module: core lifecycle methods
impl TransactionManager {
    pub fn begin(&self, ...) -> ...
    pub fn commit(&self, ...) -> ...
    pub fn abort(&self, ...) -> ...
}

// In submodule: validation and conflict detection
// txn_manager/validation.rs
impl TransactionManager {
    pub(crate) fn validate_read_set(&self, ...) -> ...
    pub(crate) fn detect_write_conflicts(&self, ...) -> ...
}

// In submodule: garbage collection
// txn_manager/gc.rs
impl TransactionManager {
    pub(crate) fn gc_sweep(&self, ...) -> ...
    pub(crate) fn advance_epoch(&self, ...) -> ...
}
```

---

## 8. Refactoring Priorities

Ordered by impact and effort:

### Phase 1 -- Quick Wins (1-2 days)

- [x] Name the 2 magic numbers in `dispatch/txn.rs` (lines 19, 144)
- [x] Add derivation comments to all `const` values in `cleis-core/src/value.rs` (memory overhead estimates)
- [x] Add cross-reference comments in Raft code linking to paper sections with context

### Phase 2 -- Moderate Refactors (3-5 days)

- [x] Split `cleis-server/src/lib.rs` (1224→1073 lines) into `connection.rs`, `shutdown.rs`, and helper functions
- [x] Restructure `MetricsRegistry` into grouped sub-structs (CommandMetrics, ConnectionMetrics, TransactionMetrics, DiskMetrics, SubscriptionMetrics)

### Phase 3 -- Larger Refactors (as needed)

- [ ] Monitor files approaching 800 lines; split only when they cross the review threshold
- [ ] Review all functions >50 lines and extract helpers where it improves readability

---

## 9. CI Enforcement

Add these checks to CI to prevent regressions:

```yaml
# In .github/workflows/ci.yml
- name: Check file sizes
  run: |
    # Flag any .rs file over 800 lines (review threshold)
    find crates/ -name '*.rs' -exec awk 'END { if (NR > 800) print NR, FILENAME }' {} \; | sort -rn | head -20
    # Fail if any file exceeds 1200 lines (hard limit)
    OVERSIZED=$(find crates/ -name '*.rs' -exec awk 'END { if (NR > 1200) print FILENAME }' {} \;)
    if [ -n "$OVERSIZED" ]; then
      echo "Files exceeding 1200 lines:" && echo "$OVERSIZED" && exit 1
    fi

- name: Check for magic numbers
  run: |
    # Advisory: flag bare numeric literals > 99 outside of const/test contexts
    rg '\b[0-9]{3,}\b' --type rust -g '!**/tests/**' -g '!**/benches/**' --count | sort -t: -k2 -rn | head -20
```

---

## 10. Review Checklist

Before merging any PR, verify:

- [ ] No new file exceeds 1200 lines (flag for review at 800)
- [ ] No new struct has more than 8 fields without grouped sub-structs
- [ ] No new function exceeds 50 lines of logic
- [ ] All numeric literals are named constants (or self-evident: 0, 1, 2)
- [ ] All constants have comments explaining _why_ that value
- [ ] All `#[allow(...)]` suppressions have justification comments
- [ ] All cross-references include enough context to understand without leaving the file
- [ ] `cargo clippy --workspace` passes with no warnings
- [ ] `cargo fmt --all -- --check` passes
