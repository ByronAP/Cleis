# Cleis Architecture

Cleis is a high-performance, in-memory key-value store built in Rust. It surpasses Redis in three dimensions: **multi-threaded engine** (thread-per-core, sharded keyspace), **true MVCC transactions** (snapshot isolation with version chains), and a **native query engine** (CQL — Cleis Query Language with secondary indexes, time-travel, and live subscriptions).

No Redis wire compatibility. Protocol: custom binary (CleisBin, MessagePack framing) + gRPC. Persistence: WAL + snapshots (default), optional RocksDB backend.

---

## Workspace Structure

```
cleis/
├── Cargo.toml                    # workspace root (resolver = "2")
├── Cargo.lock
├── .cargo/config.toml            # target-cpu=native, mold linker
├── crates/
│   ├── cleis-core/               # Layer 0: Value, Key, HLCTimestamp, TxnId, errors
│   ├── cleis-codec/              # Layer 0: CleisBin frame encode/decode (MessagePack)
│   ├── cleis-proto/              # Layer 0: build.rs compiles proto/ → tonic stubs
│   ├── cleis-storage/            # Layer 1: StorageBackend trait, WAL, snapshots, RocksDB adapter
│   ├── cleis-mvcc/               # Layer 1: VersionChain, TransactionManager, GarbageCollector
│   ├── cleis-engine/             # Layer 2: Shard, ShardMap (ArcSwap), IndexRegistry, TTL wheel
│   ├── cleis-cql/                # Layer 2: logos lexer → winnow parser → planner → executor
│   ├── cleis-raft/               # Layer 2: openraft FSM, log entry types, state machine
│   ├── cleis-cluster/            # Layer 3: SWIM gossip, swarm controller, peer mesh, key locks
│   ├── cleis-server/             # Layer 4: TCP/TLS/QUIC listener, dispatch, protocol DTOs, gRPC
│   ├── cleis-admin/              # Layer 4: admin gRPC, Prometheus /metrics, OTEL exporter
│   └── cleis-cli/                # Layer 5: REPL (rustyline), scripting, cluster mgmt
├── proto/
│   ├── admin.proto               # admin gRPC RPCs (node info, shard map, slow log)
│   └── cluster.proto             # internal cluster Raft + gossip RPCs
├── dashboard/                    # Svelte + Vite web admin UI
├── tests/
│   ├── integration/              # cross-crate integration tests
│   └── fixtures/
├── benches/                      # criterion benchmarks
├── docs/
├── config/cleis.toml.example
└── deploy/
    ├── Dockerfile
    ├── docker-compose.yml
    ├── kubernetes/               # operator + manifests
    └── helm/cleis/
```

---

## Crate Dependency Graph

```
cleis-core  (no internal deps)
    ├── cleis-codec
    ├── cleis-storage
    └── cleis-mvcc
            └── cleis-engine
                    ├── cleis-cql
                    ├── cleis-raft
                    └── cleis-cluster
                            └── cleis-server
                                    ├── cleis-admin
                                    └── cleis-cli
cleis-proto  (standalone; used by server, admin, cli)
```

Lower layers must never depend on higher layers. All shared dependency versions live in `[workspace.dependencies]` in the root `Cargo.toml`.

### Per-Crate `Cargo.toml` Dependencies

**cleis-core**: `bytes`, `serde`, `thiserror`, `ordered-float`, `indexmap`
**cleis-codec**: `cleis-core`, `bytes`, `rmp-serde`, `tokio-util` (codec), `lz4_flex`
**cleis-proto**: `tonic`, `prost` (via `tonic-build` in build.rs)
**cleis-storage**: `cleis-core`, `bytes`, `bincode`, `crc32fast`, `memmap2`, `rocksdb` (optional)
**cleis-mvcc**: `cleis-core`, `cleis-storage`, `parking_lot`, `crossbeam-epoch`, `papaya`
**cleis-engine**: `cleis-core`, `cleis-mvcc`, `cleis-storage`, `cleis-codec`, `tokio`, `arc-swap`, `ahash`, `dashmap`
**cleis-cql**: `cleis-core`, `cleis-engine`, `logos`, `winnow`
**cleis-raft**: `cleis-core`, `cleis-engine`, `openraft`, `cleis-proto`
**cleis-cluster**: `cleis-core`, `cleis-engine`, `cleis-raft`, `cleis-proto`, `rand`
**cleis-server**: `cleis-core`, `cleis-codec`, `cleis-engine`, `cleis-cql`, `cleis-cluster`, `cleis-proto`, `tokio`, `tonic`, `rustls`, `tokio-rustls`, `tracing`
**cleis-admin**: `cleis-core`, `cleis-engine`, `cleis-proto`, `axum`, `prometheus-client`, `opentelemetry-otlp`, `tracing-opentelemetry`, `rust-embed`
**cleis-cli**: `cleis-core`, `cleis-codec`, `cleis-proto`, `clap`, `rustyline`, `tonic`

---

## Key Dependencies

| Crate | Version | Purpose |
|---|---|---|
| `tokio` | 1.x, features=["full"] | Async runtime, thread-per-core model |
| `tonic` | 0.12 | gRPC server/client codegen |
| `prost` | 0.13 | Protocol Buffers codegen |
| `rmp-serde` | 1.x | MessagePack serde for CleisBin payloads |
| `openraft` | 0.9 | Raft consensus FSM |
| `papaya` | 0.1 | Lock-free concurrent HashMap (hot read path) |
| `dashmap` | 6.x | Write-heavy concurrent HashMap (indexes) |
| `arc-swap` | 1.x | Lock-free atomic pointer swap (ShardMap) |
| `ahash` | 0.8 | Fast non-crypto hash for key routing |
| `logos` | 0.14 | CQL lexer codegen via derive macro |
| `winnow` | 0.6 | CQL parser combinator |
| `bytes` | 1.x | Zero-copy byte buffers |
| `crossbeam-epoch` | 0.9 | Epoch-based reclamation for MVCC GC |
| `parking_lot` | 0.12 | Fast mutex/rwlock for per-key write locks |
| `lz4_flex` | 0.11 | Frame compression (CleisBin FLAG_COMPRESS) |
| `rustls` + `tokio-rustls` | latest | TLS termination |
| `axum` | 0.7 | Admin HTTP server + Prometheus endpoint |
| `tracing` | 0.1 | Structured logging framework |
| `opentelemetry-otlp` | 0.17 | OTLP trace exporter |
| `prometheus-client` | 0.22 | Prometheus metrics exposition |
| `criterion` | 0.5 | Microbenchmarks |
| `proptest` | 1.x | Property-based tests |
| `rocksdb` | 0.22, optional | Pluggable persistent backend |
| `bincode` | 2.x | Snapshot serialization |
| `crc32fast` | 1.x | WAL entry checksums |
| `memmap2` | 0.9 | Memory-mapped WAL files |
| `ordered-float` | 4.x | Ordered f64 for sorted sets |
| `indexmap` | 2.x | Insertion-ordered map for Value::Map |
| `rust-embed` | 8.x | Embed dashboard static assets in admin binary |
| `uuid` | 1.x, features=["v7"] | Time-ordered UUIDs for TxnId cluster mode |

---

## Core Type Model (`cleis-core`)

### HLCTimestamp

Hybrid Logical Clock: 48-bit wall-clock milliseconds + 16-bit logical counter packed into a single `u64`. Provides causal ordering across nodes without tight clock synchronization.

```rust
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
pub struct HLCTimestamp(u64);

impl HLCTimestamp {
    pub const ZERO: Self = HLCTimestamp(0);
    pub const MAX:  Self = HLCTimestamp(u64::MAX);

    pub fn new(wall_ms: u64, logical: u16) -> Self {
        HLCTimestamp((wall_ms << 16) | logical as u64)
    }

    pub fn wall_ms(self) -> u64 { self.0 >> 16 }
    pub fn logical(self) -> u16 { self.0 as u16 }

    /// Generate a timestamp for the current instant. Guarantees monotonicity
    /// by advancing logical counter if wall clock hasn't moved.
    pub fn now(last: &AtomicU64) -> Self {
        let wall = system_time_ms();
        loop {
            let prev = HLCTimestamp(last.load(Ordering::Acquire));
            let next = if wall > prev.wall_ms() {
                HLCTimestamp::new(wall, 0)
            } else {
                // Wall clock hasn't advanced; increment logical
                HLCTimestamp::new(prev.wall_ms(), prev.logical().wrapping_add(1))
            };
            if last.compare_exchange(prev.0, next.0, Ordering::AcqRel, Ordering::Acquire).is_ok() {
                return next;
            }
        }
    }

    /// Called when receiving a message from another node.
    /// Advances local clock to be >= max(local, remote) + 1 logical tick.
    /// Max drift tolerance: if remote wall is >500ms ahead, reject the message.
    pub fn advance_on_receive(last: &AtomicU64, remote: HLCTimestamp) -> Result<Self, ClockDriftError> {
        let wall = system_time_ms();
        if remote.wall_ms() > wall + MAX_CLOCK_DRIFT_MS {
            return Err(ClockDriftError { local_ms: wall, remote_ms: remote.wall_ms() });
        }
        // Same CAS loop as now(), but also incorporates remote timestamp
        // ...
    }
}

const MAX_CLOCK_DRIFT_MS: u64 = 500;
```

### TxnId

```rust
/// Transaction identifier.
/// Single-node: monotonic u64 counter from AtomicU64.
/// Cluster mode: (NodeId:u16, counter:u48) packed into u64 to guarantee
/// globally unique TxnIds without coordination.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
pub struct TxnId(u64);

impl TxnId {
    pub fn node_id(self) -> u16 { (self.0 >> 48) as u16 }
    pub fn counter(self) -> u64 { self.0 & 0x0000_FFFF_FFFF_FFFF }
}
```

### ShardId and NodeId

```rust
#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Serialize, Deserialize)]
pub struct ShardId(pub u16);  // 0..1023

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug, Serialize, Deserialize)]
pub struct NodeId(pub u64);   // unique per cluster node (from config or auto-generated)
```

### Value

```rust
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum Value {
    Bytes(Bytes),
    Int(i64),
    Float(OrderedFloat<f64>),
    Bool(bool),
    Null,
    List(Vec<Value>),
    Map(IndexMap<Bytes, Value>),       // insertion-ordered
    Set(BTreeSet<Bytes>),              // sorted byte-comparable members
    ZSet(BTreeMap<OrderedFloat<f64>, Bytes>),  // score → member
    Stream(VecDeque<StreamEntry>),
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StreamEntry {
    pub id:     HLCTimestamp,          // auto-assigned monotonic ID
    pub fields: IndexMap<Bytes, Value>,
}
```

### Key

```rust
/// Full qualified key. The namespace acts as the "collection" in CQL.
/// Wire format: namespace + ":" + raw are concatenated for hashing.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Key {
    pub namespace: Bytes,   // e.g. "users", "sessions" — used by CQL `FROM` clause
    pub raw:       Bytes,   // the actual key within the namespace
}

impl Key {
    /// Combined bytes used for shard routing hash.
    pub fn routing_key(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(self.namespace.len() + 1 + self.raw.len());
        buf.extend_from_slice(&self.namespace);
        buf.push(b':');
        buf.extend_from_slice(&self.raw);
        buf
    }
}
```

### TtlPolicy

```rust
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TtlPolicy {
    /// Absolute wall-clock expiry. Key is deleted after this HLC wall time.
    pub expires_at:   Option<HLCTimestamp>,
    /// Sliding window: reset expires_at to now + idle_timeout on every read access.
    /// Only effective if expires_at is also set.
    pub idle_timeout: Option<Duration>,
}
```

### Error Hierarchy

```rust
// cleis-core/src/error.rs

#[derive(Debug, thiserror::Error)]
pub enum CleisError {
    #[error("transaction error: {0}")]
    Txn(#[from] TxnError),
    #[error("storage error: {0}")]
    Storage(#[from] StorageError),
    #[error("codec error: {0}")]
    Codec(#[from] CodecError),
    #[error("query error: {0}")]
    Query(#[from] CqlError),
    #[error("cluster error: {0}")]
    Cluster(#[from] ClusterError),
    #[error("auth error: {0}")]
    Auth(#[from] AuthError),
}

#[derive(Debug, thiserror::Error)]
pub enum TxnError {
    #[error("write-write conflict on key {key:?} at ts {conflict_ts}")]
    WriteConflict { key: Key, conflict_ts: HLCTimestamp },
    #[error("transaction {0} not found (expired or already committed)")]
    NotFound(TxnId),
    #[error("transaction {0} already committed")]
    AlreadyCommitted(TxnId),
    #[error("transaction {0} timed out after {1:?}")]
    Timeout(TxnId, Duration),
    #[error("deadlock detected involving transaction {0}")]
    Deadlock(TxnId),
}

#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    #[error("WAL write failed: {0}")]
    WalWrite(#[source] std::io::Error),
    #[error("WAL CRC mismatch at seq {seq_no}: expected {expected:#010x}, got {actual:#010x}")]
    WalCorruption { seq_no: u64, expected: u32, actual: u32 },
    #[error("snapshot write failed for shard {shard_id}: {source}")]
    SnapshotWrite { shard_id: ShardId, #[source] source: std::io::Error },
    #[error("snapshot not found for shard {0}")]
    SnapshotNotFound(ShardId),
}

#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    #[error("invalid magic bytes: expected 0xC1E1, got {0:#06x}")]
    BadMagic(u16),
    #[error("unsupported protocol version {0}")]
    UnsupportedVersion(u8),
    #[error("payload exceeds max size: {size} > {max}")]
    PayloadTooLarge { size: u32, max: u32 },
    #[error("MessagePack decode failed: {0}")]
    MsgpackDecode(#[source] rmp_serde::decode::Error),
    #[error("unknown command code {0:#06x}")]
    UnknownCommand(u16),
    #[error("lz4 decompression failed: {0}")]
    DecompressFailed(String),
}

#[derive(Debug, thiserror::Error)]
pub enum CqlError {
    #[error("syntax error at position {pos}: {message}")]
    SyntaxError { pos: usize, message: String },
    #[error("unknown collection: {0}")]
    UnknownCollection(String),
    #[error("unknown index: {0}")]
    UnknownIndex(String),
    #[error("field path {path} not found in value")]
    FieldNotFound { path: String },
    #[error("type mismatch: expected {expected}, got {actual}")]
    TypeError { expected: String, actual: String },
    #[error("index {name} already exists on collection {collection}")]
    IndexAlreadyExists { name: String, collection: String },
}

#[derive(Debug, thiserror::Error)]
pub enum ClusterError {
    #[error("node {0} is not reachable")]
    NodeUnreachable(NodeId),
    #[error("shard {0} has no assigned primary")]
    ShardOrphaned(ShardId),
    #[error("clock drift too large: local={local_ms}ms, remote={remote_ms}ms")]
    ClockDrift { local_ms: u64, remote_ms: u64 },
    #[error("raft error: {0}")]
    Raft(String),
    #[error("rebalance in progress, retry after completion")]
    RebalanceInProgress,
}

#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    #[error("invalid credentials")]
    InvalidCredentials,
    #[error("permission denied: {action} on {resource}")]
    PermissionDenied { action: String, resource: String },
    #[error("authentication required")]
    NotAuthenticated,
}

/// Clock drift specific error (used by HLCTimestamp)
#[derive(Debug, thiserror::Error)]
#[error("clock drift exceeds {MAX_CLOCK_DRIFT_MS}ms: local={local_ms}ms, remote={remote_ms}ms")]
pub struct ClockDriftError {
    pub local_ms: u64,
    pub remote_ms: u64,
}
```

---

## MVCC Engine (`cleis-mvcc`)

Each key owns an immutable singly-linked version chain (newest → oldest). Readers never block writers. Writers only acquire per-key locks at commit time.

### Version & VersionChain

```rust
// cleis-mvcc/src/version.rs

/// A single immutable version in a key's history.
/// Versions form a singly-linked list: head (newest) → ... → tail (oldest).
/// Once created, a Version is never mutated — only the head pointer changes.
pub struct Version {
    pub commit_ts:  HLCTimestamp,
    pub written_by: TxnId,
    pub value:      Option<Arc<Value>>,    // None = tombstone (key deleted)
    pub expires_at: Option<HLCTimestamp>,  // absolute TTL from TtlPolicy
    pub prev:       Option<Arc<Version>>,  // next-older version
}

/// Thread-safe wrapper for the head of a version chain.
/// The head is swapped atomically via ArcSwap on commit.
pub struct VersionChain {
    head: ArcSwap<Version>,
}

impl VersionChain {
    /// Create a new chain with a single initial version.
    pub fn new(version: Arc<Version>) -> Self {
        VersionChain { head: ArcSwap::new(version) }
    }

    /// Return the newest version visible at `read_ts`.
    /// Walks the chain from head toward tail. Skips expired versions
    /// (comparing expires_at against current wall clock, not read_ts).
    /// Returns None if no visible version exists (all expired or all tombstoned).
    pub fn visible_at(&self, read_ts: HLCTimestamp) -> Option<Arc<Version>> {
        let now_wall = system_time_ms();
        let mut cursor = Some(self.head.load_full());
        while let Some(v) = cursor {
            if v.commit_ts <= read_ts {
                // Check expiry against real wall clock (not snapshot time)
                if let Some(exp) = v.expires_at {
                    if exp.wall_ms() <= now_wall {
                        return None; // expired — treat as if key doesn't exist
                    }
                }
                // Skip tombstones — return None to indicate "key deleted at this snapshot"
                if v.value.is_none() {
                    return None;
                }
                return Some(v);
            }
            cursor = v.prev.clone();
        }
        None // no version old enough for this snapshot
    }

    /// Prepend a new version as head. Called by TransactionManager::commit().
    /// The new version's `prev` must already point to the current head.
    pub fn prepend(&self, new_head: Arc<Version>) {
        self.head.store(new_head);
    }

    /// Return the latest commit_ts on this chain (head's timestamp).
    pub fn latest_ts(&self) -> HLCTimestamp {
        self.head.load().commit_ts
    }
}
```

### WriteIntent

```rust
// cleis-mvcc/src/transaction.rs

/// A buffered write that hasn't been applied to a version chain yet.
/// Lives in a Transaction's write_buffer until COMMIT.
pub struct WriteIntent {
    /// None = delete (will create a tombstone Version).
    pub value:      Option<Arc<Value>>,
    /// TTL to apply. Resolved to absolute HLCTimestamp at commit time.
    pub ttl:        Option<TtlPolicy>,
}
```

### Transaction

```rust
/// State machine for a single transaction.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TxnState {
    Active,
    Committed,
    Aborted,
}

pub struct Transaction {
    pub id:           TxnId,
    pub state:        TxnState,
    /// Snapshot timestamp — all reads see the DB as of this moment.
    pub read_ts:      HLCTimestamp,
    /// Assigned at commit time. All new versions use this as commit_ts.
    pub commit_ts:    Option<HLCTimestamp>,
    /// Buffered writes, keyed by full Key. Applied to version chains at commit.
    pub write_buffer: BTreeMap<Key, WriteIntent>,
    /// Keys read during this transaction.
    /// Stored as (Key, version_commit_ts_seen). Used for:
    /// 1. Future SSI upgrade (detect read-write conflicts)
    /// 2. Diagnostic: which keys were observed
    pub read_set:     BTreeMap<Key, HLCTimestamp>,
    /// Created-at wall time, for timeout enforcement.
    pub created_at:   Instant,
    /// Max duration before auto-abort. Default: 30s. Configurable per-txn.
    pub timeout:      Duration,
}
```

### TransactionManager

```rust
// cleis-mvcc/src/txn_manager.rs

/// Central coordinator for all transactions on this node.
/// One instance per node, shared across all shard threads via Arc.
pub struct TransactionManager {
    /// Monotonic counter for single-node TxnId allocation.
    /// In cluster mode, upper 16 bits are set to this node's NodeId.
    next_txn_id:   AtomicU64,
    /// HLC clock state (the last-issued timestamp, used by HLCTimestamp::now).
    clock:         AtomicU64,
    /// Active transactions. Lock-free reads via papaya; mutations are rare.
    active_txns:   papaya::HashMap<TxnId, parking_lot::Mutex<Transaction>>,
    /// The minimum read_ts among all active transactions.
    /// GC cannot remove versions with commit_ts >= this value.
    /// Updated on txn commit/abort by scanning active_txns.
    min_read_ts:   AtomicU64,
    /// Channel to notify GC of dirty keys that may need version pruning.
    gc_notify:     mpsc::UnboundedSender<Key>,
    /// Per-key write locks. Acquired at commit time, released after version chain update.
    /// Using a sharded lock map to reduce contention.
    /// Key: hash of Key's routing_key(). Value: TxnId holding the lock.
    write_locks:   DashMap<u64, TxnId>,
    /// Node ID (0 for single-node, set from config in cluster mode).
    node_id:       u16,
}

impl TransactionManager {
    /// Begin a new transaction. Returns the TxnId.
    /// Allocates a monotonic TxnId, snapshots read_ts from the HLC clock.
    pub fn begin(&self, timeout: Option<Duration>) -> TxnId {
        let id = TxnId(((self.node_id as u64) << 48) | self.next_txn_id.fetch_add(1, Ordering::Relaxed));
        let read_ts = HLCTimestamp::now(&self.clock);
        let txn = Transaction {
            id,
            state: TxnState::Active,
            read_ts,
            commit_ts: None,
            write_buffer: BTreeMap::new(),
            read_set: BTreeMap::new(),
            created_at: Instant::now(),
            timeout: timeout.unwrap_or(Duration::from_secs(30)),
        };
        self.active_txns.pin().insert(id, parking_lot::Mutex::new(txn));
        id
    }

    /// Record a read for SSI tracking.
    pub fn record_read(&self, txn_id: TxnId, key: &Key, version_ts: HLCTimestamp) { /* ... */ }

    /// Buffer a write intent. No locks acquired yet.
    pub fn buffer_write(&self, txn_id: TxnId, key: Key, intent: WriteIntent) -> Result<(), TxnError> { /* ... */ }

    /// Commit protocol:
    ///
    /// 1. Collect all keys from write_buffer.
    /// 2. Sort keys by routing_key() to prevent deadlocks (global lock ordering).
    /// 3. For each key, acquire write lock in write_locks DashMap:
    ///    - If lock is held by another TxnId, wait up to 100ms then abort with Deadlock.
    /// 4. For each locked key, check the version chain's latest_ts():
    ///    - If latest_ts > txn.read_ts → WriteConflict (another txn committed after our snapshot).
    /// 5. If all checks pass: advance HLC to get commit_ts.
    /// 6. For each key in write_buffer:
    ///    a. Create new Version { commit_ts, written_by: txn_id, value, expires_at, prev: current_head }.
    ///    b. Call version_chain.prepend(new_version).
    ///    c. Append to WAL: WalEntry { seq_no, shard_id, ts: commit_ts, op, key, value }.
    ///    d. Update secondary indexes (if any).
    ///    e. Notify gc_notify channel with the key.
    /// 7. Release all write locks.
    /// 8. Mark txn as Committed, remove from active_txns.
    /// 9. Recalculate min_read_ts.
    /// 10. Evaluate live query predicates against written keys, push matching StreamFrames.
    ///
    /// Returns commit_ts on success.
    pub fn commit(
        &self,
        txn_id: TxnId,
        shard_accessor: &ShardAccessor,
        wal: &dyn StorageBackend,
    ) -> Result<HLCTimestamp, TxnError> { /* ... */ }

    /// Abort: discard write_buffer, release any held locks, remove from active_txns.
    pub fn abort(&self, txn_id: TxnId) -> Result<(), TxnError> { /* ... */ }

    /// Called periodically and after every commit/abort.
    /// Scans active_txns for the minimum read_ts.
    fn recalc_min_read_ts(&self) {
        let guard = self.active_txns.pin();
        let min = guard.iter()
            .map(|(_, txn)| txn.lock().read_ts)
            .min()
            .unwrap_or(HLCTimestamp::MAX);
        self.min_read_ts.store(min.0, Ordering::Release);
    }

    /// Auto-abort transactions that exceed their timeout.
    /// Called from a background tokio task every 1 second.
    pub fn reap_expired(&self) {
        let now = Instant::now();
        let guard = self.active_txns.pin();
        let expired: Vec<TxnId> = guard.iter()
            .filter(|(_, txn)| {
                let t = txn.lock();
                t.state == TxnState::Active && now.duration_since(t.created_at) > t.timeout
            })
            .map(|(id, _)| *id)
            .collect();
        for id in expired {
            let _ = self.abort(id);
        }
    }
}
```

### GarbageCollector

```rust
// cleis-mvcc/src/gc.rs

/// Background version chain pruner.
/// Runs as a dedicated tokio task per shard (or a global task that round-robins shards).
///
/// Algorithm:
/// 1. Receive dirty key notifications from gc_notify channel.
/// 2. Batch up to 256 keys per GC cycle.
/// 3. Read min_read_ts from TransactionManager (the horizon).
/// 4. For each key, walk its version chain:
///    a. Find the newest version with commit_ts <= horizon. This is the "stable version."
///    b. Drop (unlink) all versions older than the stable version.
///       They are unreachable by any active transaction.
///    c. If the stable version is a tombstone AND no version is newer than it,
///       remove the key entirely from the shard's data map.
/// 5. Sleep 10ms between cycles to avoid starving data threads.
///
/// Memory reclamation: old Arc<Version> nodes are freed when their refcount
/// hits zero (which happens when we set prev = None on the stable version).
pub struct GarbageCollector {
    txn_mgr:      Arc<TransactionManager>,
    dirty_keys:   mpsc::UnboundedReceiver<Key>,
    shard_handles: Vec<ShardHandle>,
    batch_size:   usize,              // default: 256
    sleep_between: Duration,          // default: 10ms
}

impl GarbageCollector {
    pub async fn run(mut self) {
        loop {
            let batch = self.collect_batch().await;
            if batch.is_empty() {
                tokio::time::sleep(self.sleep_between).await;
                continue;
            }
            let horizon = HLCTimestamp(self.txn_mgr.min_read_ts.load(Ordering::Acquire));
            for key in batch {
                self.prune_key(&key, horizon).await;
            }
        }
    }

    async fn collect_batch(&mut self) -> Vec<Key> {
        let mut batch = Vec::with_capacity(self.batch_size);
        // Non-blocking drain up to batch_size keys
        while batch.len() < self.batch_size {
            match self.dirty_keys.try_recv() {
                Ok(key) => batch.push(key),
                Err(_)  => break,
            }
        }
        if batch.is_empty() {
            // Block on at least one key to avoid busy-spinning
            if let Some(key) = self.dirty_keys.recv().await {
                batch.push(key);
            }
        }
        batch
    }

    async fn prune_key(&self, key: &Key, horizon: HLCTimestamp) {
        // Send a GC message to the owning shard via ShardMessage::Gc { key, horizon }
        // The shard thread performs the actual chain truncation since it owns the data.
    }
}
```

---

## Sharding & Thread Model (`cleis-engine`)

### Shard

```rust
// cleis-engine/src/shard.rs

pub const DEFAULT_SHARD_COUNT: u16 = 1024;

/// One logical shard. Lives on exactly one tokio worker thread.
/// Never Send — accessed only via ShardMessage channel from other threads.
pub struct Shard {
    pub id:          ShardId,
    /// Primary data store: key → version chain.
    /// papaya::HashMap for lock-free concurrent reads.
    pub data:        papaya::HashMap<Key, VersionChain>,
    /// Secondary indexes registered on this shard's namespace.
    pub indexes:     IndexRegistry,
    /// Per-shard WAL segment writer (writes are sequential within a shard).
    pub wal:         WalSegmentWriter,
    /// Hierarchical timing wheel for TTL expiry.
    /// Tick granularity: 1 second. Wheel size: 3600 slots (1 hour).
    /// Keys with TTL > 1 hour cascade to a second-level wheel (1-slot = 1 hour, 24 slots).
    pub ttl_wheel:   TimingWheel,
    /// Live query subscriptions active on this shard.
    pub live_queries: Vec<LiveQueryHandle>,
    /// Per-shard metrics counters.
    pub stats:       ShardStats,
}

pub struct ShardStats {
    pub gets:         AtomicU64,
    pub sets:         AtomicU64,
    pub deletes:      AtomicU64,
    pub txn_commits:  AtomicU64,
    pub txn_aborts:   AtomicU64,
    pub gc_pruned:    AtomicU64,
    pub key_count:    AtomicU64,
    pub memory_bytes: AtomicU64,  // approximate, updated on set/delete
}
```

### TimingWheel

```rust
// cleis-engine/src/ttl.rs

/// Two-level hierarchical timing wheel for TTL expiry.
///
/// Level 0: 3600 slots, 1-second granularity (covers 0–1 hour).
/// Level 1: 24 slots, 1-hour granularity (covers 1–24 hours).
/// Keys with TTL > 24 hours: stored in an overflow BTreeMap<HLCTimestamp, Vec<Key>>
/// and re-inserted into the wheel when they fall within range.
///
/// Every 1 second, the shard's event loop calls tick(). This:
/// 1. Advances level-0 cursor by one slot.
/// 2. Drains all keys in the current slot.
/// 3. For each key, checks if it's still expired (TTL may have been refreshed by sliding TTL).
/// 4. If expired, deletes the key (creates a tombstone version).
/// 5. Every 3600 ticks, cascades one slot from level-1 into level-0.
pub struct TimingWheel {
    level0:   [Vec<Key>; 3600],
    level1:   [Vec<Key>; 24],
    overflow: BTreeMap<u64, Vec<Key>>,  // wall_ms → keys
    cursor0:  usize,
    cursor1:  usize,
}
```

### ShardMessage

```rust
// cleis-engine/src/message.rs

pub enum ShardMessage {
    // === Data operations ===
    Get {
        key:     Key,
        read_ts: HLCTimestamp,
        reply:   oneshot::Sender<Result<Option<Arc<Value>>, CleisError>>,
    },
    Set {
        key:     Key,
        value:   Arc<Value>,
        ttl:     Option<TtlPolicy>,
        reply:   oneshot::Sender<Result<(), CleisError>>,
    },
    Delete {
        key:     Key,
        reply:   oneshot::Sender<Result<bool, CleisError>>,  // true if key existed
    },
    Exists {
        key:     Key,
        read_ts: HLCTimestamp,
        reply:   oneshot::Sender<bool>,
    },

    // === Transaction operations (cross-shard 2PC) ===
    TxnPrepare {
        txn_id:  TxnId,
        key:     Key,
        intent:  WriteIntent,
        reply:   oneshot::Sender<Result<(), TxnError>>,
    },
    TxnCommit {
        txn_id:    TxnId,
        key:       Key,
        commit_ts: HLCTimestamp,
        reply:     oneshot::Sender<Result<(), TxnError>>,
    },
    TxnAbort {
        txn_id: TxnId,
        key:    Key,
    },

    // === GC ===
    GcPrune {
        key:     Key,
        horizon: HLCTimestamp,
    },

    // === Index operations ===
    IndexScan {
        index_id: String,
        range:    KeyRange,
        limit:    usize,
        read_ts:  HLCTimestamp,
        reply:    oneshot::Sender<Vec<(Key, Arc<Value>)>>,
    },

    // === TTL ===
    TtlTick,  // sent every 1 second by a dedicated timer task

    // === Cluster ===
    /// Transfer a batch of key-version pairs to this shard (during rebalancing).
    IngestBatch {
        entries: Vec<(Key, Vec<Arc<Version>>)>,
        reply:   oneshot::Sender<Result<(), CleisError>>,
    },
    /// Drain keys in a hash range for migration to another node.
    DrainRange {
        range:  std::ops::Range<u64>,  // ahash range
        reply:  oneshot::Sender<Vec<(Key, Vec<Arc<Version>>)>>,
    },
}

pub struct ShardHandle {
    pub id:     ShardId,
    pub sender: mpsc::Sender<ShardMessage>,  // bounded, capacity = 8192
}
```

### Shard Event Loop

```rust
// cleis-engine/src/shard.rs

impl Shard {
    /// Main event loop. Runs on a dedicated tokio blocking thread.
    /// Processes messages sequentially within this shard — no internal locking needed.
    pub async fn run(mut self, mut rx: mpsc::Receiver<ShardMessage>) {
        while let Some(msg) = rx.recv().await {
            match msg {
                ShardMessage::Get { key, read_ts, reply } => {
                    let result = self.handle_get(&key, read_ts);
                    let _ = reply.send(result);
                }
                ShardMessage::Set { key, value, ttl, reply } => {
                    let result = self.handle_set(key, value, ttl);
                    let _ = reply.send(result);
                }
                ShardMessage::TtlTick => {
                    self.ttl_wheel.tick(&mut self.data);
                }
                ShardMessage::GcPrune { key, horizon } => {
                    self.prune_version_chain(&key, horizon);
                }
                // ... other handlers
                _ => { /* dispatch to appropriate handler */ }
            }
        }
    }
}
```

### ShardMap (Consistent Hash Ring)

```rust
// cleis-engine/src/shard_map.rs

/// Immutable snapshot of the shard assignment.
/// Published atomically via ArcSwap on rebalance.
pub struct ShardMap {
    /// Consistent hash ring: sorted vec of (hash_point, ShardId, NodeId).
    /// Each physical node gets `vnodes_per_node` entries in the ring.
    ring:             Vec<(u64, ShardId, NodeId)>,
    /// Direct lookup: ShardId → (primary NodeId, Vec<replica NodeId>).
    assignments:      HashMap<ShardId, ShardAssignment>,
    /// Map version, monotonically increasing. Committed via Raft in cluster mode.
    version:          u64,
    /// Virtual nodes per physical node (default: 128).
    vnodes_per_node:  usize,
    /// Total shard count (default: 1024).
    shard_count:      u16,
}

pub struct ShardAssignment {
    pub primary:  NodeId,
    pub replicas: Vec<NodeId>,  // ordered by preference
}

pub type SharedShardMap = Arc<ArcSwap<ShardMap>>;

impl ShardMap {
    /// Route a key to its shard. O(log N) binary search on the ring.
    pub fn route(&self, key: &Key) -> ShardId {
        let hash = ahash::RandomState::with_seeds(0, 0, 0, 0).hash_one(key.routing_key());
        let idx = self.ring.partition_point(|&(h, _, _)| h < hash) % self.ring.len();
        self.ring[idx].1
    }

    /// Which node owns a given shard (primary)?
    pub fn primary_for(&self, shard: ShardId) -> Option<NodeId> {
        self.assignments.get(&shard).map(|a| a.primary)
    }

    /// Is a given shard local to this node?
    pub fn is_local(&self, shard: ShardId, this_node: NodeId) -> bool {
        self.primary_for(shard) == Some(this_node)
    }
}
```

### Backpressure

When a shard's `mpsc::Sender` is full (capacity 8192), the sending task (server connection handler) awaits on `sender.send()`. This naturally throttles clients sending to an overloaded shard. The server connection handler has its own timeout (default 5 seconds) — if the shard doesn't drain in time, the client receives a `ResponseCode::ServerBusy (0x00FE)` error.

---

## CleisBin Wire Protocol (`cleis-codec`)

### Frame Layout — 20-byte fixed header

```
Byte offset:
 0-1    Magic:          0xC1 0xE1
 2      Version:        0x01
 3      Flags:          see below
 4-11   Correlation ID: u64 LE (for request/response multiplexing)
 12-13  Command Code:   u16 LE (request) or Response Code (response)
 14-15  Reserved:       0x00 0x00
 16-19  Payload Length:  u32 LE (byte count of payload, after header)
 20+    Payload:         MessagePack-encoded body (may be lz4-compressed)

If flags & FLAG_TXN (0x04):
  Bytes 20-27 are TxnId (u64 LE), and MessagePack payload starts at byte 28.
  Payload Length still counts from byte 20 (includes the 8-byte TxnId).
```

### Flags

| Bit | Constant | Meaning |
|---|---|---|
| 0x01 | `FLAG_STREAM` | This frame is part of a streaming sequence (live query, replication) |
| 0x02 | `FLAG_COMPRESS` | Payload is lz4-frame-compressed after MessagePack encoding |
| 0x04 | `FLAG_TXN` | 8-byte TxnId is prepended to payload |
| 0x08 | `FLAG_LAST` | Final frame in a streaming sequence |

### Command Codes (u16 LE)

```
── Data operations ──
0x0001  Get         { key: str }                              → { value: Value | null }
0x0002  Set         { key: str, value: Value, ttl?: u64 }     → { ok: bool }
0x0003  Delete      { key: str }                              → { deleted: bool }
0x0004  Exists      { key: str }                              → { exists: bool }
0x0010  MGet        { keys: [str] }                           → { values: [Value | null] }
0x0011  MSet        { entries: [{key, value, ttl?}] }         → { ok: bool }

── Transaction operations ──
0x0020  TxnBegin    { timeout_ms?: u64 }                      → { txn_id: u64 }
0x0021  TxnCommit   {}                                        → { commit_ts: u64 }
0x0022  TxnAbort    {}                                        → { ok: bool }
0x0023  TxnGet      { key: str }                              → { value: Value | null }
0x0024  TxnSet      { key: str, value: Value, ttl?: u64 }     → { ok: bool }
0x0025  TxnDelete   { key: str }                              → { deleted: bool }

── CQL operations ──
0x0030  Query       { cql: str }                              → { rows: [{key, value}], count: u64 }
0x0031  Subscribe   { cql: str }                              → stream of { event: str, key: str, old?: Value, new?: Value }
0x0032  Unsubscribe { subscription_id: u64 }                  → { ok: bool }

── Admin/utility ──
0x00F0  Ping        {}                                        → { pong: str }
0x00F1  Info        { section?: str }                         → { info: Map }
0x00F2  Auth        { username: str, password: str }          → { ok: bool, token?: str }
0x00F3  ClusterInfo {}                                        → { nodes: [...], shard_map_version: u64 }
```

### Response Codes (u16 LE, in the cmd_code field of response frames)

```
0x0000  Ok
0x0001  NotFound          — key does not exist
0x0002  TxnConflict       — write-write conflict, transaction aborted
0x0003  Expired           — key exists but TTL expired
0x0004  AlreadyExists     — SET ... IF NOT EXISTS failed
0x0010  AuthRequired      — must AUTH before issuing commands
0x0011  AuthFailed        — bad credentials
0x0012  PermissionDenied  — ACL blocks this operation
0x0020  BadRequest        — malformed payload or unknown command
0x0021  SyntaxError       — CQL parse error (message in payload)
0x00FE  ServerBusy        — shard backpressure, client should retry
0x00FF  InternalError     — unexpected server error
```

### Codec Structs

```rust
// cleis-codec/src/frame.rs

bitflags::bitflags! {
    pub struct FrameFlags: u8 {
        const STREAM   = 0x01;
        const COMPRESS = 0x02;
        const TXN      = 0x04;
        const LAST     = 0x08;
    }
}

pub struct Frame {
    pub correlation_id: u64,
    pub flags:          FrameFlags,
    pub code:           u16,       // Command or ResponseCode
    pub txn_id:         Option<TxnId>,
    pub payload:        Bytes,     // raw MessagePack (decompressed)
}

/// tokio_util::codec::Decoder + Encoder implementation.
/// Decoder state machine:
///   1. Read 20 bytes (header). Validate magic = 0xC1E1, version = 0x01.
///   2. Extract payload_len from bytes 16-19.
///   3. If payload_len > MAX_PAYLOAD_SIZE (default 64 MB), return CodecError::PayloadTooLarge.
///   4. Read payload_len bytes.
///   5. If FLAG_TXN, extract first 8 bytes as TxnId, remaining = msgpack body.
///   6. If FLAG_COMPRESS, lz4-decompress the msgpack body.
///   7. Return Frame.
pub struct FrameCodec {
    max_payload_size: u32,  // configurable, default 64 MB
}
```

### Connection Multiplexing

Each TCP connection supports multiple in-flight requests via `correlation_id`. The server maintains a `HashMap<u64, oneshot::Sender<Frame>>` per connection. When a response is ready, it's sent to the matching correlation_id's sender. Clients can pipeline up to 256 concurrent requests per connection (configurable via `max_inflight_per_conn` in config).

---

## Server & Session Model (`cleis-server`)

### Connection Lifecycle

```
Client TCP connect
  → [optional] TLS handshake (rustls)
  → Frame read loop starts
  → If auth is enabled: first frame must be Auth (0x00F2)
     → Server validates credentials against ACL config
     → Returns Auth response with session token
     → All subsequent frames on this connection inherit the auth context
  → Command dispatch loop:
     1. Read Frame from FrameCodec
     2. Deserialize MessagePack payload into command-specific struct
     3. Route to handler:
        a. Non-transactional: route key → shard → send ShardMessage → await reply
        b. Transactional (FLAG_TXN set): look up Transaction in TransactionManager
           → buffer or commit/abort as appropriate
        c. CQL Query: parse CQL → plan → execute across shards → aggregate
        d. Subscribe: register LiveQuery, begin streaming frames back
     4. Serialize response → Frame → write to connection
  → On disconnect: abort any active transactions for this session, unregister live queries
```

### Server Module Structure

The `cleis-server` crate is organized into three primary modules:

| Module | Purpose |
|---|---|
| `lib.rs` | Server entry point (`run()`), TCP accept loop, per-connection handler, `Session` type |
| `dispatch.rs` | Command routing table: each `Command` code maps to a focused handler function |
| `protocol.rs` | All 15 wire protocol DTOs (request/response structs for MessagePack serde) |

### Command Dispatch

```rust
// cleis-server/src/dispatch.rs

/// Routes decoded frames to the appropriate handler.
/// Both CleisBin (TCP), QUIC, and gRPC calls converge on this dispatcher.
pub async fn dispatch(
    engine: &Engine,
    frame: Frame,
    session: &mut Session,
) -> Frame {
    match Command::from_code(frame.code) {
        Ok(Command::Ping) => dispatch_ping(frame.correlation_id),
        Ok(Command::Get) => dispatch_get(engine, frame.correlation_id, &frame.payload).await,
        Ok(Command::Set) => dispatch_set(engine, frame.correlation_id, &frame.payload).await,
        Ok(Command::Delete) => dispatch_delete(engine, frame.correlation_id, &frame.payload).await,
        Ok(Command::TxnBegin) => dispatch_txn_begin(engine, frame.correlation_id, &frame.payload, session),
        Ok(Command::TxnCommit) => dispatch_txn_commit(engine, frame.correlation_id, session).await,
        Ok(Command::Query) => dispatch_query(engine, frame.correlation_id, &frame.payload).await,
        // ... 15 handlers total, one per command code
        _ => make_error_response(frame.correlation_id, ResponseCode::BadRequest, "unknown command"),
    }
}
```

Each handler (`dispatch_get`, `dispatch_set`, etc.) is a focused function with its own doc comment.
DTO types are in `cleis-server/src/protocol.rs` (e.g., `GetRequest`, `SetRequest`, `OkResponse`, etc.).
```

### Session

```rust
// cleis-server/src/session.rs

/// Per-connection state.
pub struct Session {
    pub id:             u64,          // unique session ID
    pub remote_addr:    SocketAddr,
    pub active_txn:     Option<TxnId>,  // at most one active txn per session
    pub authenticated:  bool,
    pub username:       Option<String>,
    pub acl_context:    Option<AclContext>,
    pub subscriptions:  Vec<SubscriptionId>,  // active live query subscriptions
    pub created_at:     Instant,
    pub last_activity:  Instant,
}
```

### Auth & ACL

```rust
// cleis-server/src/auth.rs

/// ACL rule: which commands a user can execute on which key patterns.
pub struct AclRule {
    pub username:     String,
    pub password_hash: String,            // argon2 hash
    pub allowed_commands: HashSet<Command>,  // empty = all commands
    pub denied_commands:  HashSet<Command>,
    pub key_patterns:     Vec<glob::Pattern>, // e.g. "users:*", "session:*"
    pub namespaces:       Vec<String>,        // which CQL collections
}

/// Loaded from config file `[auth]` section.
pub struct AclConfig {
    pub enabled: bool,
    pub users:   Vec<AclRule>,
}
```

### gRPC ↔ CleisBin ↔ QUIC Convergence

All three transport protocols route through the same `dispatch::dispatch()` function. The gRPC service impl deserializes protobuf requests into the same internal command structs, calls the dispatch function, and serializes the result back to protobuf. This ensures identical behavior regardless of protocol.

### QUIC Transport

Cleis also accepts connections via QUIC (default port `6383`). The QUIC listener uses the same CleisBin frame format as TCP — each QUIC bidirectional stream carries one request-response pair.

```rust
// cleis-server/src/quic.rs

pub struct QuicConfig {
    pub bind_addr: SocketAddr,   // default: 0.0.0.0:6383
    pub cert_pem: Option<String>,
    pub key_pem: Option<String>,
}

/// Start the QUIC listener. Each connection can open multiple bidirectional
/// streams, each handling one request-response pair using the CleisBin
/// frame format (same wire protocol as TCP, but over QUIC streams).
pub async fn start_quic_listener(
    quic_config: QuicConfig,
    engine: Arc<Engine>,
) -> Result<(), Box<dyn std::error::Error>>
```

- ALPN protocol identifier: `cleisbin/1`
- If no TLS cert/key is provided, a self-signed cert is generated at startup.
- Keep-alive interval: 15 seconds (prevents NAT timeout).
- Max concurrent bidirectional streams per connection: 256.

---

## CQL — Cleis Query Language (`cleis-cql`)

### Formal Grammar (EBNF)

```ebnf
statement       ::= get_stmt | set_stmt | delete_stmt | select_stmt
                  | subscribe_stmt | unsubscribe_stmt
                  | create_index_stmt | drop_index_stmt
                  | txn_block

get_stmt        ::= "GET" key_literal

set_stmt        ::= "SET" key_literal value_expr
                     ( "TTL" integer )?
                     ( "IF" "NOT" "EXISTS" )?

delete_stmt     ::= "DELETE" key_literal
                  | "DELETE" "FROM" collection "WHERE" predicate

select_stmt     ::= "SELECT" field_list "FROM" collection
                     ( "WHERE" predicate )?
                     ( "ORDER" "BY" field_path ( "ASC" | "DESC" ) )?
                     ( "LIMIT" integer )?
                     ( "AS" "OF" "TIMESTAMP" timestamp_expr )?
                     ( "AS" "OF" "TRANSACTION" txn_id_literal )?

subscribe_stmt  ::= "SUBSCRIBE" "TO" collection
                     ( "WHERE" predicate )?
                     ( "YIELD" event_types )?

unsubscribe_stmt::= "UNSUBSCRIBE" subscription_id

create_index_stmt ::= "CREATE" "INDEX" identifier
                      "ON" collection
                      "USING" index_type
                      "(" field_path ")"

drop_index_stmt ::= "DROP" "INDEX" identifier "ON" collection

txn_block       ::= "BEGIN" "TRANSACTION" statement+ ( "COMMIT" | "ROLLBACK" )

field_list      ::= "*" | field_path ( "," field_path )*
field_path      ::= "$." identifier ( "." identifier | "[" integer "]" )*
predicate       ::= comparison
                  | predicate "AND" predicate
                  | predicate "OR" predicate
                  | "NOT" predicate
                  | "(" predicate ")"
                  | field_path "IN" "(" value_list ")"
                  | field_path "BETWEEN" value_expr "AND" value_expr
                  | field_path "MATCHES" string_literal    -- regex match
comparison      ::= field_path comp_op value_expr
comp_op         ::= "=" | "!=" | ">" | ">=" | "<" | "<="

value_expr      ::= string_literal | integer | float | "true" | "false" | "null"
                  | json_object | json_array
                  | field_path                              -- reference to another field
                  | field_path ( "+" | "-" | "*" | "/" ) value_expr  -- arithmetic

timestamp_expr  ::= "NOW()" ( "-" duration )?
duration        ::= integer ( "s" | "m" | "h" | "d" )

event_types     ::= event_type ( "," event_type )*
event_type      ::= "INSERT" | "UPDATE" | "DELETE" | "ALL"

key_literal     ::= string_literal
collection      ::= identifier                              -- maps to Key.namespace
index_type      ::= "HASH" | "BTREE" | "FULLTEXT"
subscription_id ::= integer
```

### Pipeline

```
Source CQL string
  → logos Lexer
       Token enum: Keyword, Ident, StringLit, IntLit, FloatLit, Dot, Dollar,
                   LParen, RParen, LBracket, RBracket, Comma, Star, Eq, Neq,
                   Gt, Gte, Lt, Lte, Plus, Minus, Slash, Asterisk
  → winnow Parser
       Produces AST: Statement enum matching the grammar above.
       Each node carries source span for error reporting.
  → SemanticAnalyzer
       1. Resolve collection names → validate namespace exists (check IndexRegistry).
       2. Resolve field paths → validate they refer to known indexed fields
          (or allow arbitrary paths with a runtime cost warning).
       3. Type-check comparisons (e.g., comparing Int to String → CqlError::TypeError).
       4. Check that AS OF TIMESTAMP is only used with SELECT.
       5. Check that SUBSCRIBE ... YIELD event types are valid.
  → QueryPlanner
       1. If WHERE predicate references an indexed field, choose IndexScan.
       2. If multiple indexes could serve the query, pick by selectivity estimate
          (maintained in IndexRegistry as approximate cardinality counters).
       3. Fall back to SeqScan (full shard scan) if no index matches.
       4. Emit PlanNode tree.
  → QueryExecutor
       1. Fan out PlanNode to all shards in the target namespace.
       2. Each shard executes locally (IndexScan or SeqScan + Filter).
       3. Merge results. Apply ORDER BY (merge sort across shards).
       4. Apply LIMIT.
       5. Return result set.
```

### Plan Nodes

```rust
pub enum PlanNode {
    /// Full scan of all keys in the namespace on each shard.
    SeqScan {
        namespace: Bytes,
        filter:    Option<Expr>,
    },
    /// Index-assisted lookup. Only reads keys matching the index range.
    IndexScan {
        index_id:  String,
        range:     IndexRange,  // e.g., BTreeRange { gte: Value::Int(25), lt: None }
        filter:    Option<Expr>, // residual filter for fields not covered by index
    },
    /// Post-filter on results from child node.
    Filter {
        input:     Box<PlanNode>,
        predicate: Expr,
    },
    /// Sort results by field.
    Sort {
        input: Box<PlanNode>,
        key:   FieldPath,
        asc:   bool,
    },
    /// Limit output count.
    Limit {
        input: Box<PlanNode>,
        n:     usize,
    },
    /// Aggregate (COUNT, SUM, AVG, MIN, MAX).
    Aggregate {
        input: Box<PlanNode>,
        ops:   Vec<AggOp>,
    },
}
```

### Index Types (Detail)

```rust
pub enum IndexType {
    Hash,
    BTree,
    FullText,
}

pub trait SecondaryIndex: Send + Sync {
    fn index_type(&self) -> IndexType;
    fn name(&self) -> &str;
    fn field_path(&self) -> &FieldPath;

    /// Insert a key with the given field value into the index.
    fn insert(&self, key: &Key, field_value: &Value);
    /// Remove a key with the given field value from the index.
    fn remove(&self, key: &Key, field_value: &Value);
    /// Update: remove old value, insert new value.
    fn update(&self, key: &Key, old: &Value, new: &Value);

    /// Lookup keys matching a point value (HASH) or range (BTREE).
    fn scan(&self, range: &IndexRange, limit: usize) -> Vec<Key>;
    /// Approximate cardinality (for query planner selectivity estimation).
    fn estimated_cardinality(&self) -> u64;
}

/// HASH index: DashMap<FieldValueHash, Vec<Key>>
/// - O(1) equality lookup.
/// - Cannot do range scans.
/// - Entries are unsorted.
pub struct HashIndex { /* ... */ }

/// BTREE index: parking_lot::RwLock<BTreeMap<ComparableFieldValue, BTreeSet<Key>>>
/// - O(log N) range scan.
/// - Sorted iteration.
/// - RwLock because BTreeMap is not concurrent — writes are infrequent relative to reads.
pub struct BTreeIndex { /* ... */ }

/// FULLTEXT index: tantivy::Index
/// - Inverted index for text search.
/// - MATCHES predicate in CQL triggers a tantivy query.
/// - Gated behind `--features fulltext` to keep the default binary small.
pub struct FullTextIndex { /* ... */ }
```

### Index Build Lifecycle

When `CREATE INDEX` is issued on a collection that already has data:

1. Index is registered in `IndexRegistry` with state `Building`.
2. A background task scans all keys in the namespace across all shards.
3. For each key, extracts the indexed field via `FieldPath`, inserts into the index.
4. During building, writes to indexed keys also update the new index (dual-write).
5. When scan completes, index transitions to state `Ready`.
6. Queries can use the index only after it reaches `Ready`.
7. Progress is reported via admin gRPC `IndexBuildProgress` call.

### Live Query Lifecycle

```rust
pub struct LiveQuery {
    pub id:             u64,            // unique subscription ID
    pub namespace:      Bytes,          // which collection to watch
    pub predicate:      Option<Expr>,   // filter (evaluated on each committed write)
    pub yield_events:   EventTypeMask,  // INSERT | UPDATE | DELETE
    pub session_id:     u64,            // which client connection to push to
    pub frame_sender:   mpsc::Sender<Frame>, // channel back to client connection
    pub created_at:     Instant,
}

/// On every committed write to a key in the watched namespace:
/// 1. Evaluate predicate against the NEW value (for INSERT/UPDATE) or OLD value (for DELETE).
/// 2. If predicate matches and event type is in yield_events:
///    a. Build a StreamFrame { event: "INSERT"|"UPDATE"|"DELETE", key, old_value?, new_value? }
///    b. Send Frame with FLAG_STREAM to the client's frame_sender.
///    c. If the channel is full (client not reading fast enough), drop the event
///       and increment a `live_query_drops` counter. Do NOT block the write path.
///
/// Unsubscribe:
/// - Client sends Unsubscribe (0x0032) with subscription_id.
/// - Or client disconnects — Session cleanup removes all LiveQueryHandles.
/// - LiveQuery is removed from the shard's live_queries vec.
```

---

## Cluster Architecture (`cleis-cluster` + `cleis-raft`)

### Swarm Mode

Cleis supports multi-master distributed operation via **Swarm Mode** — all nodes are writable with configurable consistency.

```rust
// cleis-cluster/src/swarm.rs

/// Orchestrates multi-master writes across the swarm.
/// Three consistency tiers:
/// - **Async**: write locally → broadcast → return immediately (LWW)
/// - **Strict**: per-key distributed lock → write → quorum ACK
/// - **ACID**: full 2PC prepare → vote → commit/abort
pub struct SwarmController {
    node_id:    u64,
    mesh:       Arc<PeerMesh>,
    lock_table: KeyLockTable,
    config:     SwarmConfig,
}
```

**Async tier** (`SwarmController::async_write`): Fire-and-forget. The local node applies the write immediately and broadcasts a `SyncWrite` message to all peers. Peers apply using last-writer-wins (HLC timestamp comparison). No coordination overhead.

**Strict tier** (`SwarmController::strict_write`): Acquires a per-key distributed lock via `KeyLockTable`, writes locally, broadcasts to peers, and waits for quorum ACKs before returning. Lock timeout is configurable (default 500ms, 3 retries with 50ms backoff).

**ACID tier** (`SwarmController::acid_commit`): Full two-phase commit for multi-key transactions:
1. Send `Prepare` to all peers with write intents + read set
2. Peers vote `PrepareOk` or `PrepareConflict` (SSI validation)
3. If all vote OK → broadcast `Commit`; else → broadcast `Abort`
4. Wait for quorum commit ACKs

#### Sync Protocol Messages

```rust
// cleis-cluster/src/sync_proto.rs

pub enum SyncMessage {
    SyncWrite { key, value, commit_ts, ttl_seconds, is_delete },
    LockRequest { key, requester_node, lock_id, timeout_ms },
    LockGranted { key, lock_id },
    LockDenied { key, holder_node },
    Unlock { key, lock_id },
    Prepare { txn_id, writes: Vec<WriteIntent>, read_set: Vec<ReadEntry> },
    PrepareOk { txn_id },
    PrepareConflict { txn_id, reason },
    Commit { txn_id, commit_entries: Vec<CommitEntry> },
    CommitAck { txn_id },
    Abort { txn_id },
    BootstrapRequest { from_node },
    BootstrapBatch { entries: Vec<SnapshotEntry>, is_last },
}
```

#### Peer Mesh

```rust
// cleis-cluster/src/peer_mesh.rs

/// QUIC-based point-to-point mesh connecting all swarm peers.
/// Maintains persistent connections, handles reconnection, and
/// provides broadcast/send operations.
pub struct PeerMesh {
    node_id:     u64,
    peers:       DashMap<u64, PeerConnection>,
    outbound_tx: UnboundedSender<OutboundMsg>,
}
```

Messages between peers are length-prefixed MessagePack frames over QUIC streams. The mesh auto-reconnects on failure.

#### Key Lock Table

```rust
// cleis-cluster/src/key_lock.rs

/// Distributed per-key lock table for the Strict tier.
/// Locks have a timeout and are automatically expired by a background task.
pub struct KeyLockTable {
    locks:         DashMap<String, LockEntry>,
    lock_timeout:  Duration,      // default: 500ms
    retry_count:   u32,           // default: 3
    retry_backoff: Duration,      // default: 50ms
}
```

### Raft (openraft)

Manages cluster **metadata only** — data writes never go through Raft.

```rust
// cleis-raft/src/state_machine.rs

/// The Raft state machine. Applied entries mutate cluster metadata.
pub struct ClusterStateMachine {
    pub shard_map:    SharedShardMap,
    pub membership:   HashMap<NodeId, NodeInfo>,
    pub config:       ClusterConfig,
    pub last_applied: u64,
}

/// Raft log entry types.
#[derive(Serialize, Deserialize)]
pub enum ClusterLogEntry {
    /// A node joined the cluster. Triggers shard rebalance computation.
    NodeJoin { node_id: NodeId, addr: SocketAddr, zone: Option<String> },
    /// A node left (graceful) or was evicted (after gossip failure detection).
    NodeLeave { node_id: NodeId },
    /// New shard map computed after membership change.
    ShardMapUpdate { new_map: ShardMap },
    /// Cluster-wide config change (e.g., replication factor).
    ConfigUpdate { key: String, value: String },
}

pub struct NodeInfo {
    pub id:         NodeId,
    pub addr:       SocketAddr,        // CleisBin address
    pub grpc_addr:  SocketAddr,        // gRPC address
    pub zone:       Option<String>,    // availability zone for rack-aware placement
    pub state:      NodeState,         // Joining | Active | Leaving | Dead
    pub joined_at:  HLCTimestamp,
}

pub enum NodeState { Joining, Active, Leaving, Dead }
```

### Gossip (SWIM)

```rust
// cleis-cluster/src/gossip.rs

/// SWIM protocol implementation for failure detection.
/// Runs independently of Raft on a UDP socket.
///
/// Protocol:
/// 1. Every PROBE_INTERVAL (default 200ms), pick a random member and send Ping.
/// 2. If Ping is not ACKed within PING_TIMEOUT (default 100ms):
///    a. Select K=3 random other members, send PingReq(target) to each.
///    b. If none of the K members can reach the target within PINGREQ_TIMEOUT (500ms):
///       c. Move target to "Suspect" state.
/// 3. If target remains Suspect for SUSPICION_TIMEOUT (default 2s) with no
///    counter-evidence (Alive message from target): mark as Dead.
/// 4. Dead nodes are reported to the Raft leader, which proposes a NodeLeave entry.
///
/// Dissemination:
/// - Piggyback cluster metadata updates on Ping/Ack messages (infection-style).
/// - Each update has an incarnation number to resolve conflicts.
pub struct SwimGossip {
    pub node_id:     NodeId,
    pub members:     HashMap<NodeId, MemberState>,
    pub socket:      UdpSocket,
    pub probe_interval:    Duration,   // 200ms
    pub ping_timeout:      Duration,   // 100ms
    pub pingreq_timeout:   Duration,   // 500ms
    pub suspicion_timeout: Duration,   // 2s
    pub k_indirect_probes: usize,      // 3
}

pub struct MemberState {
    pub addr:         SocketAddr,
    pub state:        SwimState,  // Alive | Suspect | Dead
    pub incarnation:  u64,
    pub last_ack:     Instant,
}
```

### Rebalancing Protocol

When a node joins or leaves, the Raft leader computes a new shard assignment:

```
1. Leader receives NodeJoin or NodeLeave (via Raft proposal or gossip Dead detection).
2. Leader computes new ShardMap:
   a. Rebuild consistent hash ring with updated membership.
   b. For each shard, determine new primary and replica assignments.
   c. Minimize shard movements: only reassign shards that must move.
3. Leader proposes ShardMapUpdate via Raft.
4. All nodes apply the new ShardMap atomically (ArcSwap).
5. Data migration begins:
   a. For each shard that moved FROM this node:
      - Send DrainRange message to the shard, collecting all key-version pairs.
      - Stream the data to the new owner via gRPC TransferShard RPC.
      - Old owner continues serving reads for this shard until new owner confirms ready.
   b. For each shard that moved TO this node:
      - Receive IngestBatch messages with key-version pairs.
      - Insert into local shard data map.
      - Confirm readiness back to the old owner.
      - Start serving reads.
   c. During migration, writes to migrating shards are queued on the NEW owner
      (the ShardMap already points clients there; ShardMessage::Set waits until
      IngestBatch completes).
6. Migration completion is confirmed via a Raft log entry.
```

### Replication Protocol

```
Primary shard processes a write:
  1. Apply to local version chain.
  2. Append to local WAL.
  3. For each replica NodeId in ShardAssignment.replicas:
     a. Send a ReplicateFrame via persistent gRPC stream to the replica node.
        ReplicateFrame contains: { shard_id, key, version (commit_ts, value, expires_at) }
     b. Replica applies the version to its local chain (no conflict detection — primary is authoritative).
     c. Replica ACKs the frame.
  4. Write is considered durable after local WAL fsync (async replication).
     Optional: configured to wait for N replica ACKs before responding to client
     (sync_replicas: 0 = async, 1 = semi-sync, len(replicas) = fully sync).

Failover:
  When gossip detects primary is Dead:
  1. Raft leader proposes NodeLeave + ShardMapUpdate promoting a replica to primary.
  2. New primary may have slightly stale data (async replication gap).
  3. Clients are redirected to new primary via updated ShardMap.
  4. Conflict resolution: last-write-wins based on HLC commit_ts.
```

---

## Persistence (`cleis-storage`)

### StorageBackend Trait

```rust
pub trait StorageBackend: Send + Sync + 'static {
    /// Append a single entry to the WAL. May buffer internally.
    fn append_wal(&self, entry: &WalEntry) -> Result<(), StorageError>;
    /// Fsync the WAL to disk. Called based on fsync_policy config.
    fn flush_wal(&self) -> Result<(), StorageError>;
    /// Write a snapshot for a single shard. Atomic (temp file + rename).
    fn write_snapshot(&self, shard_id: ShardId, data: &[u8]) -> Result<(), StorageError>;
    /// Read the latest snapshot for a shard. Returns None if no snapshot exists.
    fn read_snapshot(&self, shard_id: ShardId) -> Result<Option<Vec<u8>>, StorageError>;
    /// Replay WAL entries starting from a sequence number.
    fn replay_wal(&self, from: WalSeqNo) -> Result<Vec<WalEntry>, StorageError>;
    /// Return the highest WAL sequence number persisted.
    fn latest_wal_seq(&self) -> Result<WalSeqNo, StorageError>;
}
```

### WalEntry

```rust
/// A single WAL record. Corresponds to one committed write.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WalEntry {
    pub seq_no:   u64,           // monotonic per-node sequence number
    pub shard_id: ShardId,
    pub ts:       HLCTimestamp,  // commit_ts of the transaction
    pub txn_id:   TxnId,
    pub op:       WalOp,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum WalOp {
    Set {
        key:        Key,
        value:      Value,
        expires_at: Option<HLCTimestamp>,
    },
    Delete {
        key: Key,
    },
    /// Multi-key transaction commit marker. Lists all keys in the transaction.
    /// Used during recovery to determine if a transaction was fully committed.
    TxnCommit {
        keys: Vec<Key>,
    },
}
```

### WAL File Format

```
File naming: wal-{node_id}-{start_seq_no}.wal
Max file size: 256 MB (configurable). New file opened when current exceeds limit.

Per-entry on-disk format (binary, not self-describing — decoded by WalEntry serde):
  [entry_len:4 LE][payload:N (bincode-encoded WalEntry)][crc32:4 LE]
  entry_len covers payload only (not the crc32).

The CRC32 covers: entry_len bytes + payload bytes (8 + N bytes total).

On corruption detection (CRC mismatch): recovery stops at the corrupt entry.
All entries before it are valid. Entries after are lost.
```

### Snapshot Format

```
File naming: snapshot-{shard_id}-{wal_seq_no}.snap
Temp file: snapshot-{shard_id}-{wal_seq_no}.snap.tmp (renamed atomically on completion)

Content: bincode-encoded SnapshotData struct.

pub struct SnapshotData {
    pub shard_id:    ShardId,
    pub wal_seq_no:  u64,        // WAL seq at time of snapshot (recovery replays from here)
    pub timestamp:   HLCTimestamp,
    /// Only the latest version of each key (no history).
    /// History is reconstructed from WAL if needed for time-travel during recovery.
    pub entries:     Vec<SnapshotEntry>,
    pub indexes:     Vec<IndexMetadata>,  // index definitions (data is rebuilt from entries)
}

pub struct SnapshotEntry {
    pub key:        Key,
    pub value:      Value,        // latest committed value
    pub commit_ts:  HLCTimestamp,
    pub expires_at: Option<HLCTimestamp>,
}
```

### Recovery Protocol

```
Node startup:
  1. For each shard assigned to this node:
     a. Find latest snapshot file: snapshot-{shard_id}-*.snap (highest wal_seq_no).
     b. Deserialize SnapshotData.
     c. Populate shard's data map with SnapshotEntry → VersionChain (single version each).
     d. Rebuild secondary indexes from entries (using stored IndexMetadata for definitions).
  2. Determine WAL replay start point: max(snapshot wal_seq_no) across all shards.
  3. Open WAL files in sequence order, replay entries with seq_no > replay_start:
     a. For each WalOp::Set: prepend a new Version to the key's chain.
     b. For each WalOp::Delete: prepend a tombstone Version.
     c. For each WalOp::TxnCommit: mark all listed keys' latest versions as committed.
        (If a TxnCommit is missing for a Set/Delete entry, that write is discarded as
        uncommitted — the transaction was in-flight at crash time.)
  4. Rebuild TTL wheels from all keys with expires_at set.
  5. Node is ready to serve traffic.

WAL compaction:
  After a successful snapshot for shard S at wal_seq_no W:
  - Delete all WAL files where max_seq_no_in_file < W.
  - Keep WAL files that contain entries with seq_no >= W (they may span the boundary).
```

### Fsync Policy

```toml
# In config file
[storage]
fsync_policy = "every_second"  # Options: "every_write", "every_second", "os_default"
# every_write:  fsync after each WAL append. Safest. ~10x slower.
# every_second: background task fsyncs every 1s. Default. Up to 1s data loss on crash.
# os_default:   rely on OS page cache flushing. Fastest. Unbounded data loss window.
```

---

## Memory Management & Eviction

```rust
// cleis-engine/src/memory.rs

/// Memory tracking and eviction policy.
/// Cleis tracks approximate memory usage per shard.
/// When total memory exceeds max_memory, eviction kicks in.
pub struct MemoryManager {
    /// Total memory limit in bytes (from config). 0 = unlimited.
    pub max_memory:     u64,
    /// Current total memory across all shards (approximate).
    pub used_memory:    AtomicU64,
    /// Eviction policy.
    pub eviction_policy: EvictionPolicy,
}

pub enum EvictionPolicy {
    /// Do not evict. Return ServerBusy error when memory is full.
    NoEviction,
    /// Evict keys with TTL set, starting with nearest expiry.
    VolatileTtl,
    /// Evict least-recently-used keys (approximated via random sampling).
    /// Sample 5 random keys from a random shard, evict the one with oldest last-access time.
    AllKeysLru { sample_size: usize },
    /// Evict least-frequently-used keys (approximated via random sampling).
    AllKeysLfu { sample_size: usize },
}

/// Memory accounting:
/// - On Set: add sizeof(Key) + sizeof(Value) + sizeof(Version) overhead to shard stats.
/// - On Delete/GC prune: subtract the same.
/// - sizeof(Value) is computed recursively for nested types (List, Map, etc.).
/// - This is approximate — Arc overhead, allocator fragmentation are not tracked precisely.
///
/// Eviction trigger:
/// - Checked before every Set command.
/// - If used_memory > max_memory:
///   1. Run one eviction cycle (evict up to 16 keys per cycle).
///   2. If still over limit after eviction, reject the Set with ServerBusy.
```

---

## Configuration Reference

```toml
# config/cleis.toml.example

[server]
bind_address = "0.0.0.0"
port = 6380                        # CleisBin TCP port
admin_port = 6382                  # Admin HTTP/gRPC port (Prometheus, dashboard)
max_connections = 10000
max_inflight_per_conn = 256        # max pipelined requests per connection
idle_timeout = "300s"              # close idle connections after this

[engine]
shard_count = 1024                 # must be power of 2, cannot change after first start
worker_threads = 0                 # 0 = auto-detect (num_cpus)
shard_channel_capacity = 8192     # bounded mpsc channel per shard
shard_busy_timeout = "5s"          # time before returning ServerBusy to client

[memory]
max_memory = "0"                   # 0 = unlimited. Examples: "4GB", "512MB"
eviction_policy = "noeviction"     # noeviction | volatile-ttl | allkeys-lru | allkeys-lfu
lru_sample_size = 5                # keys sampled per eviction cycle

[storage]
backend = "wal"                    # inmemory | wal | rocksdb
data_dir = "./data"
fsync_policy = "every_second"      # every_write | every_second | os_default
wal_max_file_size = "256MB"
snapshot_interval = "300s"          # auto-snapshot every 5 minutes
snapshot_min_wal_entries = 10000   # only snapshot if WAL has this many new entries

[tls]
enabled = false
cert_file = ""
key_file = ""
ca_file = ""                       # for mTLS client verification

[auth]
enabled = false
# Users defined inline or in a separate ACL file
# [[auth.users]]
# username = "admin"
# password_hash = "$argon2id$..."
# commands = ["*"]                 # all commands
# key_patterns = ["*"]             # all keys

[cluster]
enabled = false
node_id = 0                        # unique, or 0 for auto-generate
advertise_address = ""             # address other nodes use to reach this node
seeds = []                         # initial seed nodes: ["10.0.0.1:6380", "10.0.0.2:6380"]
replication_factor = 3
sync_replicas = 0                  # 0=async, 1=semi-sync, N=wait for N ACKs
vnodes_per_node = 128

[cluster.gossip]
bind_port = 7380                   # UDP port for SWIM
probe_interval = "200ms"
ping_timeout = "100ms"
suspicion_timeout = "2s"

[cluster.raft]
election_timeout_min = "150ms"
election_timeout_max = "300ms"
heartbeat_interval = "50ms"

[logging]
level = "info"                     # trace | debug | info | warn | error
format = "json"                    # json | pretty
otlp_endpoint = ""                 # e.g., "http://localhost:4317" for OTEL collector

[metrics]
prometheus_enabled = true          # exposed on admin_port at /metrics
```

---

## gRPC Service Definitions

### Data-Path gRPC (Deprecated)

> **Note:** Data-path gRPC has been removed. All client data operations use the CleisBin protocol exclusively. The service definition below is retained for historical reference.

### `proto/cleis.proto` (Removed)

```protobuf
syntax = "proto3";
package cleis.v1;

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

message GetRequest { string key = 1; }
message GetResponse {
  bool found = 1;
  bytes value = 2;             // MessagePack-encoded Value
  uint64 version_ts = 3;       // commit_ts of the returned version
}

message SetRequest {
  string key = 1;
  bytes value = 2;             // MessagePack-encoded Value
  optional uint64 ttl_seconds = 3;
  bool if_not_exists = 4;
}
message SetResponse { bool ok = 1; bool already_existed = 2; }

message DeleteRequest { string key = 1; }
message DeleteResponse { bool deleted = 1; }

message MGetRequest { repeated string keys = 1; }
message MGetResponse { repeated GetResponse values = 1; }

message MSetRequest {
  repeated SetRequest entries = 1;
}
message MSetResponse { bool ok = 1; }

message TxnBeginRequest { optional uint64 timeout_ms = 1; }
message TxnBeginResponse { uint64 txn_id = 1; }

message TxnGetRequest { uint64 txn_id = 1; string key = 2; }
message TxnGetResponse { bool found = 1; bytes value = 2; }

message TxnSetRequest { uint64 txn_id = 1; string key = 2; bytes value = 3; optional uint64 ttl_seconds = 4; }
message TxnSetResponse { bool ok = 1; }

message TxnDeleteRequest { uint64 txn_id = 1; string key = 2; }
message TxnDeleteResponse { bool deleted = 1; }

message TxnCommitRequest { uint64 txn_id = 1; }
message TxnCommitResponse { uint64 commit_ts = 1; }

message TxnAbortRequest { uint64 txn_id = 1; }
message TxnAbortResponse { bool ok = 1; }

message QueryRequest { string cql = 1; }
message QueryResponse {
  repeated QueryRow rows = 1;
  uint64 total_count = 2;
}
message QueryRow { string key = 1; bytes value = 2; }

message SubscribeRequest { string cql = 1; }
message SubscribeEvent {
  string event_type = 1;       // "INSERT" | "UPDATE" | "DELETE"
  string key = 2;
  optional bytes old_value = 3;
  optional bytes new_value = 4;
  uint64 timestamp = 5;
}
```

### `proto/cluster.proto`

```protobuf
syntax = "proto3";
package cleis.cluster.v1;

service ClusterInternal {
  // Raft RPCs (proxied to openraft)
  rpc AppendEntries(AppendEntriesRequest) returns (AppendEntriesResponse);
  rpc Vote(VoteRequest) returns (VoteResponse);
  rpc InstallSnapshot(InstallSnapshotRequest) returns (InstallSnapshotResponse);

  // Data replication
  rpc ReplicateStream(stream ReplicateFrame) returns (stream ReplicateAck);

  // Shard migration
  rpc TransferShard(stream ShardBatch) returns (TransferShardResponse);
}

message ReplicateFrame {
  uint32 shard_id = 1;
  string key = 2;
  bytes value = 3;               // MessagePack-encoded Value (null = tombstone)
  uint64 commit_ts = 4;
  optional uint64 expires_at = 5;
}
message ReplicateAck { uint64 acked_ts = 1; }

message ShardBatch {
  uint32 shard_id = 1;
  repeated ShardEntry entries = 2;
  bool is_last = 3;             // final batch in this shard transfer
}
message ShardEntry {
  string key = 1;
  bytes value = 2;
  uint64 commit_ts = 3;
  optional uint64 expires_at = 4;
}
message TransferShardResponse { bool ok = 1; }

// Raft messages follow openraft's wire format — omitted here for brevity.
// See openraft documentation for AppendEntries/Vote/InstallSnapshot schemas.
```

### `proto/admin.proto`

```protobuf
syntax = "proto3";
package cleis.admin.v1;

service Admin {
  rpc NodeInfo(NodeInfoRequest) returns (NodeInfoResponse);
  rpc ClusterInfo(ClusterInfoRequest) returns (ClusterInfoResponse);
  rpc ShardMap(ShardMapRequest) returns (ShardMapResponse);
  rpc SlowLog(SlowLogRequest) returns (SlowLogResponse);
  rpc TriggerSnapshot(TriggerSnapshotRequest) returns (TriggerSnapshotResponse);
  rpc IndexList(IndexListRequest) returns (IndexListResponse);
  rpc IndexBuildProgress(IndexBuildProgressRequest) returns (IndexBuildProgressResponse);
}

message NodeInfoResponse {
  uint64 node_id = 1;
  string version = 2;
  uint64 uptime_seconds = 3;
  uint64 connected_clients = 4;
  uint64 used_memory_bytes = 5;
  uint64 max_memory_bytes = 6;
  uint64 total_keys = 7;
  uint64 total_commands_processed = 8;
}
// ... remaining messages follow naturally from RPCs
```

---

## Admin & Observability (`cleis-admin`)

### Prometheus Metrics

```
# Shard-level
cleis_shard_ops_total{shard="0", op="get"}            counter
cleis_shard_ops_total{shard="0", op="set"}            counter
cleis_shard_ops_total{shard="0", op="delete"}         counter
cleis_shard_key_count{shard="0"}                       gauge
cleis_shard_memory_bytes{shard="0"}                    gauge

# Transaction
cleis_txn_active_count                                 gauge
cleis_txn_commits_total                                counter
cleis_txn_aborts_total{reason="conflict|timeout|deadlock"} counter
cleis_txn_duration_seconds                             histogram (p50, p90, p99)

# MVCC GC
cleis_gc_versions_pruned_total                         counter
cleis_gc_cycle_duration_seconds                        histogram

# Connection
cleis_connections_active                               gauge
cleis_connections_total                                counter

# Cluster
cleis_cluster_node_count                               gauge
cleis_cluster_shard_map_version                        gauge
cleis_replication_lag_seconds{node="1"}                gauge

# Query engine
cleis_cql_queries_total{type="select|subscribe"}      counter
cleis_cql_query_duration_seconds                       histogram
cleis_cql_slow_queries_total                           counter (query > 100ms)

# Live queries
cleis_live_query_active_count                          gauge
cleis_live_query_events_pushed_total                   counter
cleis_live_query_events_dropped_total                  counter

# Memory
cleis_memory_used_bytes                                gauge
cleis_memory_max_bytes                                 gauge
cleis_evictions_total                                  counter
```

---

## Build Phases

### Phase 1 — Core Engine (Single Node, Basic Ops)
1. `cleis-core`: all types (`HLCTimestamp`, `TxnId`, `ShardId`, `NodeId`, `Key`, `Value`, `TtlPolicy`, all error types)
2. `cleis-codec`: `FrameCodec` (encode/decode), `FrameFlags`, command/response code enums
3. `cleis-mvcc`: `Version`, `VersionChain`, `WriteIntent`, `Transaction`, `TransactionManager` (single-key txns only), `GarbageCollector`
4. `cleis-storage`: `StorageBackend` trait, `InMemoryBackend`, `WalBackend` (write + replay), `WalEntry`
5. `cleis-engine`: `Shard`, `ShardMessage`, `ShardHandle`, `ShardMap` (single-node, static), `ShardStats`, `TimingWheel`
6. `cleis-server`: TCP listener, `FrameCodec` integration, `Session`, `CommandDispatcher` (GET/SET/DELETE/EXISTS/MGET/MSET/PING)
7. `cleis-cli`: basic REPL with `clap` + `rustyline`, connects via CleisBin

**Milestone**: single-node server handling basic KV ops over CleisBin. WAL durability. TTL expiry.

### Phase 2 — Transactions & Rich Data Types
1. Multi-key transactions in `TransactionManager` (TxnBegin/TxnGet/TxnSet/TxnCommit/TxnAbort)
2. Cross-shard 2PC via `ShardMessage::TxnPrepare`/`TxnCommit`/`TxnAbort`
3. All `Value` variants with type-specific commands (LPUSH, SADD, ZADD, XADD, etc.)
4. Sliding TTL (`idle_timeout`) support in `TimingWheel`
5. Snapshot persistence (`write_snapshot`/`read_snapshot`) + recovery protocol
6. Memory tracking + eviction policies

**Milestone**: full MVCC transactions, all data types, persistence + recovery, memory limits.

### Phase 3 — Query Engine
1. `cleis-cql`: `logos` lexer, `winnow` parser, AST types
2. `SemanticAnalyzer` + `QueryPlanner` + `QueryExecutor`
3. `HashIndex` + `BTreeIndex` implementations, `IndexRegistry`
4. `CREATE INDEX`/`DROP INDEX` + background index build
5. `SELECT`/`WHERE`/`ORDER BY`/`LIMIT` execution across shards
6. `AS OF TIMESTAMP` time-travel reads
7. `SUBSCRIBE TO`/`UNSUBSCRIBE` live queries + `LiveQuery` lifecycle
8. Optional: `FullTextIndex` behind `--features fulltext`

**Milestone**: CQL queries with secondary indexes, live subscriptions, time-travel.

### Phase 4 — Clustering
1. `cleis-proto`: compile `cluster.proto`, `admin.proto`
2. `cleis-raft`: `ClusterStateMachine`, `ClusterLogEntry`, openraft integration
3. `cleis-cluster`: `SwimGossip`, consistent hash ring, `ShardMap` recomputation
4. Multi-node key routing via `ShardMap`
5. Shard migration (`TransferShard` gRPC, `DrainRange`/`IngestBatch` messages)
6. Async replication (`ReplicateStream` gRPC)
7. Auth/ACL (`AclConfig`, `AclRule`, `Auth` command handler)

**Milestone**: multi-node cluster with auto-discovery, rebalancing, replication, failover.

### Phase 5 — Production Readiness
1. `cleis-admin`: admin gRPC handlers, Prometheus `/metrics`, OTEL trace exporter
2. Svelte dashboard (embedded via `rust-embed`)
3. TLS everywhere (CleisBin, gRPC, admin HTTP) via `rustls`
4. `RocksDbBackend` implementation behind `--features rocksdb`
5. `cleis-proto`: compile admin protobuf definitions
6. Kubernetes operator + Helm chart
7. SDK clients (Rust, Go, Python, TypeScript, C#, Java) using CleisBin
8. Comprehensive integration test harness (Docker Compose multi-node)
9. `cargo-fuzz` targets for CleisBin decoder and CQL parser

**Milestone**: production-deployable system with monitoring, TLS, K8s support, client SDKs.

---

## Testing Strategy

| Layer | Approach | Key Scenarios |
|---|---|---|
| `cleis-core` | Unit tests + `proptest` | HLCTimestamp monotonicity, Value serde round-trip, Key::routing_key uniqueness |
| `cleis-codec` | Unit + `proptest` + `cargo-fuzz` | Frame encode/decode round-trip, corrupt frame handling, max payload rejection, lz4 round-trip |
| `cleis-mvcc` | Unit + concurrent stress | Version chain visibility correctness, write-write conflict detection, GC doesn't prune visible versions, transaction timeout/abort, deadlock detection |
| `cleis-storage` | Unit + crash simulation | WAL write + replay correctness, CRC corruption detection, snapshot write + read, recovery protocol (snapshot + WAL replay) |
| `cleis-engine` | Unit + integration | Shard routing consistency, TTL wheel tick expiry, ShardMessage dispatch, backpressure (full channel), memory accounting |
| `cleis-cql` | Unit + golden tests | Lexer token output, parser AST snapshots (insta crate), planner index selection, query execution correctness, live query event delivery |
| `cleis-cluster` | Integration (multi-process) | Raft leader election, node join/leave, shard rebalance data integrity, gossip failure detection, replication consistency |
| End-to-end | Docker Compose harness | Multi-node cluster: write on node A, read on node B. Kill a node, verify failover. Run SUBSCRIBE, verify events arrive. |
| Benchmarks | `criterion` | Single-node GET/SET throughput (target: >1M ops/sec), p99 latency under MVCC, CQL SELECT with index vs SeqScan, concurrent transaction commit rate |
| Protocol fuzz | `cargo-fuzz` | Random byte streams to FrameCodec decoder, random CQL strings to parser |
