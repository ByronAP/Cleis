//! Engine orchestrator: shard lifecycle, background tasks, and key routing.
//!
//! The [`Engine`] is the top-level entry point for the Cleis data plane.
//! It spawns shard event loops, the TTL timer, the transaction reaper, and
//! the GC router, then exposes key-based routing to the appropriate shard.

use cleis_core::{Key, NodeId, ShardId};
use cleis_mvcc::TransactionManager;
use cleis_storage::{SnapshotData, SnapshotEntry, StorageBackend, WalEntry, WalOp};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::mpsc;

use crate::index_registry::IndexRegistry;
use crate::memory::{EvictionPolicy, MemoryManager};
use crate::message::{ShardHandle, ShardMessage};
use crate::shard::Shard;
use crate::shard_map::{self, ShardMap, SharedShardMap};

/// Callback invoked when a key is evicted from memory.
/// Args: (key_bytes, value_bytes, expires_at_ms). Writes key to cold storage.
pub type EvictFn = Arc<dyn Fn(&[u8], &[u8], u64) + Send + Sync>;

/// Callback invoked when a key expires via TTL.
/// Args: (key_bytes). Deletes the key from cold storage.
pub type ExpireFn = Arc<dyn Fn(&[u8]) + Send + Sync>;

/// Callback invoked when a key is deleted via TTL expiry, carrying the full Key
/// for collection-aware LiveQuery notifications.
/// Args: (key, commit_timestamp).
pub type TtlDeleteFn = Arc<dyn Fn(&cleis_core::Key, cleis_core::HLCTimestamp) + Send + Sync>;

// ── Default configuration constants ───────────────────────────────────

/// Default number of shards (architecture specifies 1024 for production).
const DEFAULT_SHARD_COUNT: u16 = 1024;

/// Default bounded channel capacity per shard.
const DEFAULT_CHANNEL_CAPACITY: usize = 8192;

/// Default transaction timeout before auto-abort (30 seconds).
const DEFAULT_TXN_TIMEOUT: Duration = Duration::from_secs(30);

/// Default maximum key size: 1 KiB.
const DEFAULT_MAX_KEY_SIZE: usize = 1024;

/// Default maximum value size: 64 MiB.
const DEFAULT_MAX_VALUE_SIZE: usize = 64 * 1024 * 1024;

/// Maximum dirty keys to buffer before flushing GC prune messages.
const GC_BATCH_SIZE: usize = 64;

/// Interval between periodic GC batch flushes.
const GC_FLUSH_INTERVAL: Duration = Duration::from_millis(100);

/// Interval between TTL tick broadcasts to all shards.
const TTL_TICK_INTERVAL: Duration = Duration::from_secs(1);

/// Default interval between periodic snapshot flushes (5 minutes).
const DEFAULT_SNAPSHOT_INTERVAL: Duration = Duration::from_secs(300);

/// Interval between transaction timeout reaping cycles.
const TXN_REAPER_INTERVAL: Duration = Duration::from_secs(1);

/// Configuration for the engine.
pub struct EngineConfig {
    /// Number of shards to create. Each shard runs on a dedicated tokio task.
    pub shard_count: u16,
    /// Node identifier (0 for single-node mode).
    pub node_id: NodeId,
    /// Bounded channel capacity per shard for async message dispatch.
    pub channel_capacity: usize,
    /// Maximum memory budget in bytes (0 = unlimited).
    pub max_memory: u64,
    /// Default transaction timeout before the reaper auto-aborts.
    pub default_txn_timeout: Duration,
    /// Whether writes should bypass channels (inline to DashMap).
    /// Set by EngineMode::resolve() at startup.
    pub inline_writes: bool,
    /// Maximum key size in bytes.
    pub max_key_size: usize,
    /// Maximum value size in bytes.
    pub max_value_size: usize,
    /// Default TTL in seconds applied when client omits TTL. 0 = no default.
    pub default_ttl_seconds: u64,
    /// Eviction policy for memory pressure.
    pub eviction_policy: EvictionPolicy,
    /// Optional callback invoked when keys are evicted — writes to cold storage.
    pub on_evict: Option<EvictFn>,
    /// Optional callback invoked when keys expire via TTL — deletes from cold storage.
    pub on_expire: Option<ExpireFn>,
    /// Optional callback invoked when keys expire via TTL — used for LiveQuery notifications.
    pub on_ttl_delete: Option<TtlDeleteFn>,
    /// Optional WAL + snapshot storage backend for persistence across restarts.
    /// When `Some`, writes are appended to the WAL and periodic snapshots are taken.
    pub storage: Option<Arc<dyn StorageBackend>>,
    /// Interval between periodic snapshot flushes. Defaults to 5 minutes.
    pub snapshot_interval: Duration,
}

impl Default for EngineConfig {
    fn default() -> Self {
        EngineConfig {
            shard_count: DEFAULT_SHARD_COUNT,
            node_id: NodeId(0),
            channel_capacity: DEFAULT_CHANNEL_CAPACITY,
            max_memory: 0, // unlimited
            default_txn_timeout: DEFAULT_TXN_TIMEOUT,
            inline_writes: false,
            max_key_size: DEFAULT_MAX_KEY_SIZE,
            max_value_size: DEFAULT_MAX_VALUE_SIZE,
            default_ttl_seconds: 0,
            eviction_policy: EvictionPolicy::NoEviction,
            on_evict: None,
            on_expire: None,
            on_ttl_delete: None,
            storage: None,
            snapshot_interval: DEFAULT_SNAPSHOT_INTERVAL,
        }
    }
}

/// The top-level engine orchestrating all shards, the transaction manager, and GC.
pub struct Engine {
    /// Handles to all shard message channels.
    pub shards: Vec<ShardHandle>,
    /// Shared shard map for key routing.
    pub shard_map: SharedShardMap,
    /// Transaction manager.
    pub txn_mgr: Arc<TransactionManager>,
    /// Memory manager.
    pub memory_mgr: Arc<MemoryManager>,
    /// Index registry for secondary indexes (shared with all shards).
    pub index_registry: Arc<IndexRegistry>,
    /// Shared HLC clock.
    pub clock: Arc<AtomicU64>,
    /// Whether to inline writes (bypass channel for SET).
    pub inline_writes: bool,
    /// Maximum key size in bytes.
    pub max_key_size: usize,
    /// Maximum value size in bytes.
    pub max_value_size: usize,
    /// Default TTL in seconds (0 = no default).
    pub default_ttl_seconds: u64,
    /// Eviction policy for memory pressure.
    pub eviction_policy: EvictionPolicy,
    /// Storage backend for WAL + snapshots (None = no persistence).
    pub storage: Option<Arc<dyn StorageBackend>>,
    /// Monotonic WAL sequence number counter.
    wal_seq: AtomicU64,
}

impl Engine {
    /// Create and start the engine with the given configuration.
    ///
    /// Spawns shard event loops and background tasks (TTL timer, txn reaper, GC router).
    pub fn start(config: EngineConfig) -> Self {
        let clock = Arc::new(AtomicU64::new(0));
        let (txn_mgr, gc_rx) =
            TransactionManager::new(config.node_id.0 as u16, config.default_txn_timeout);

        let shard_map =
            shard_map::new_shared(ShardMap::single_node(config.shard_count, config.node_id));

        let memory_mgr = Arc::new(MemoryManager::new(
            config.max_memory,
            config.eviction_policy.clone(),
        ));

        let index_registry = Arc::new(IndexRegistry::new());

        // Spawn shards
        let mut handles = Vec::with_capacity(config.shard_count as usize);
        for i in 0..config.shard_count {
            let (tx, rx) = mpsc::channel(config.channel_capacity);
            let (shard, data, stats, last_access, access_count) = Shard::new_shared(
                ShardId(i),
                clock.clone(),
                txn_mgr.clone(),
                memory_mgr.clone(),
                index_registry.clone(),
                config.on_evict.clone(),
                config.on_expire.clone(),
                config.on_ttl_delete.clone(),
            );
            tokio::spawn(shard.run(rx));

            handles.push(ShardHandle {
                id: ShardId(i),
                sender: tx,
                data,
                clock: clock.clone(),
                stats,
                memory_mgr: memory_mgr.clone(),
                last_access,
                access_count,
            });
        }

        // Spawn TTL tick timer (every 1 second, sends TtlTick to all shards)
        {
            let shard_senders: Vec<_> = handles.iter().map(|h| h.sender.clone()).collect();
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(TTL_TICK_INTERVAL);
                loop {
                    interval.tick().await;
                    for sender in &shard_senders {
                        let _ = sender.try_send(ShardMessage::TtlTick);
                    }
                }
            });
        }

        // Spawn transaction reaper (every 1 second, aborts expired transactions)
        {
            let txn_mgr_clone = txn_mgr.clone();
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(TXN_REAPER_INTERVAL);
                loop {
                    interval.tick().await;
                    txn_mgr_clone.reap_expired();
                }
            });
        }

        // Spawn GC router: receives dirty key notifications from TransactionManager
        // and routes GcPrune messages to the appropriate shard.
        {
            let shard_map_gc = shard_map.clone();
            let shard_senders: Vec<_> = handles.iter().map(|h| (h.id, h.sender.clone())).collect();
            let txn_mgr_gc = txn_mgr.clone();
            tokio::spawn(async move {
                Self::gc_router(gc_rx, shard_map_gc, shard_senders, txn_mgr_gc).await;
            });
        }

        // --- Recovery: load snapshots + replay WAL ---
        let mut wal_seq_start = 0u64;
        if let Some(ref storage) = config.storage {
            // Phase 1: Load snapshots for each shard
            for i in 0..config.shard_count {
                let shard_id = ShardId(i);
                match storage.read_snapshot(shard_id) {
                    Ok(Some(data)) => {
                        match SnapshotData::from_bytes(&data) {
                            Ok(snap) => {
                                tracing::info!(
                                    "Loaded snapshot for shard {} ({} entries, wal_seq={})",
                                    i,
                                    snap.entries.len(),
                                    snap.wal_seq_no
                                );
                                wal_seq_start = wal_seq_start.max(snap.wal_seq_no);
                                // Ingest snapshot entries into shard
                                let handle = &handles[i as usize];
                                for entry in &snap.entries {
                                    let val = Arc::new(entry.value.clone());
                                    let ts = entry.commit_ts;
                                    let version = Arc::new(cleis_mvcc::Version {
                                        commit_ts: ts,
                                        written_by: cleis_core::TxnId::new(0),
                                        value: Some(val),
                                        expires_at: entry.expires_at,
                                        prev: None,
                                    });
                                    handle.data.insert(
                                        entry.key.clone(),
                                        Arc::new(cleis_mvcc::VersionChain::new(version)),
                                    );
                                }
                            }
                            Err(e) => {
                                tracing::warn!(
                                    "Failed to deserialize snapshot for shard {}: {}",
                                    i,
                                    e
                                );
                            }
                        }
                    }
                    Ok(None) => {} // No snapshot for this shard
                    Err(e) => {
                        tracing::warn!("Failed to read snapshot for shard {}: {}", i, e);
                    }
                }
            }

            // Phase 2: Replay WAL from the snapshot point forward
            match storage.replay_wal(wal_seq_start) {
                Ok(entries) => {
                    tracing::info!(
                        "Replaying {} WAL entries from seq {}",
                        entries.len(),
                        wal_seq_start
                    );
                    for wal_entry in &entries {
                        wal_seq_start = wal_seq_start.max(wal_entry.seq_no);
                        let shard_idx = wal_entry.shard_id.0 as usize;
                        if shard_idx >= handles.len() {
                            continue;
                        }
                        let handle = &handles[shard_idx];
                        match &wal_entry.op {
                            WalOp::Set {
                                key,
                                value,
                                expires_at,
                            } => {
                                let val = Arc::new(value.clone());
                                let version = Arc::new(cleis_mvcc::Version {
                                    commit_ts: wal_entry.ts,
                                    written_by: wal_entry.txn_id,
                                    value: Some(val),
                                    expires_at: *expires_at,
                                    prev: None,
                                });
                                handle.data.insert(
                                    key.clone(),
                                    Arc::new(cleis_mvcc::VersionChain::new(version)),
                                );
                            }
                            WalOp::Delete { key } => {
                                handle.data.remove(key);
                            }
                            WalOp::TxnCommit { .. } => {
                                // Marker only — individual ops already replayed
                            }
                        }
                    }
                    tracing::info!("WAL replay complete (last seq={})", wal_seq_start);
                }
                Err(e) => {
                    tracing::error!(
                        "WAL replay failed: {} — starting with snapshot data only",
                        e
                    );
                }
            }
        }

        // --- Periodic snapshot timer ---
        if let Some(ref storage) = config.storage {
            let snap_storage = storage.clone();
            let snap_handles: Vec<_> = handles.iter().map(|h| (h.id, h.data.clone())).collect();
            let snap_clock = clock.clone();
            let snap_interval = config.snapshot_interval;
            let shard_count = config.shard_count;
            let index_registry_snap = index_registry.clone();
            tokio::spawn(async move {
                let mut interval = tokio::time::interval(snap_interval);
                interval.tick().await; // Skip first immediate tick
                loop {
                    interval.tick().await;
                    tracing::info!("Starting periodic snapshot ({} shards)", shard_count);
                    for (shard_id, data) in &snap_handles {
                        let wal_seq = snap_storage.latest_wal_seq().unwrap_or(0);
                        let ts = cleis_core::HLCTimestamp::now(&snap_clock);
                        let entries: Vec<SnapshotEntry> = data
                            .iter()
                            .filter_map(|entry| {
                                let chain = entry.value();
                                let head = chain.head();
                                head.value.as_ref().map(|v| SnapshotEntry {
                                    key: entry.key().clone(),
                                    value: v.as_ref().clone(),
                                    commit_ts: head.commit_ts,
                                    expires_at: head.expires_at,
                                })
                            })
                            .collect();
                        let indexes: Vec<cleis_storage::IndexMetadata> = index_registry_snap
                            .list_all_indexes()
                            .into_iter()
                            .map(|(collection, idx)| cleis_storage::IndexMetadata {
                                name: idx.name().to_string(),
                                namespace: collection,
                                field_path: idx.field_path().to_string(),
                                index_type: match idx.index_type() {
                                    crate::index::IndexType::Hash => "hash".to_string(),
                                    crate::index::IndexType::BTree => "btree".to_string(),
                                    crate::index::IndexType::FullText => "fulltext".to_string(),
                                },
                            })
                            .collect();

                        let snap = SnapshotData {
                            shard_id: *shard_id,
                            wal_seq_no: wal_seq,
                            timestamp: ts,
                            entries,
                            indexes,
                        };
                        match snap.to_bytes() {
                            Ok(bytes) => {
                                if let Err(e) = snap_storage.write_snapshot(*shard_id, &bytes) {
                                    tracing::warn!(
                                        "Snapshot write failed for shard {}: {}",
                                        shard_id.0,
                                        e
                                    );
                                }
                            }
                            Err(e) => {
                                tracing::warn!(
                                    "Snapshot serialize failed for shard {}: {}",
                                    shard_id.0,
                                    e
                                );
                            }
                        }
                    }
                    tracing::info!("Periodic snapshot complete");
                }
            });
        }

        Engine {
            shards: handles,
            shard_map,
            txn_mgr,
            memory_mgr,
            index_registry,
            clock,
            inline_writes: config.inline_writes,
            max_key_size: config.max_key_size,
            max_value_size: config.max_value_size,
            default_ttl_seconds: config.default_ttl_seconds,
            eviction_policy: config.eviction_policy.clone(),
            storage: config.storage.clone(),
            wal_seq: AtomicU64::new(wal_seq_start + 1),
        }
    }

    /// Background task: routes GC pruning messages to the appropriate shard.
    async fn gc_router(
        mut gc_rx: mpsc::UnboundedReceiver<Key>,
        shard_map: SharedShardMap,
        shard_senders: Vec<(ShardId, mpsc::Sender<ShardMessage>)>,
        txn_mgr: Arc<TransactionManager>,
    ) {
        // Batch dirty keys and process every 100ms or when batch is full
        let mut batch: Vec<Key> = Vec::with_capacity(GC_BATCH_SIZE);
        let mut interval = tokio::time::interval(GC_FLUSH_INTERVAL);

        loop {
            tokio::select! {
                key = gc_rx.recv() => {
                    match key {
                        Some(k) => {
                            batch.push(k);
                            if batch.len() >= GC_BATCH_SIZE {
                                Self::flush_gc_batch(&batch, &shard_map, &shard_senders, &txn_mgr);
                                batch.clear();
                            }
                        }
                        None => break, // Channel closed
                    }
                }
                _ = interval.tick() => {
                    if !batch.is_empty() {
                        Self::flush_gc_batch(&batch, &shard_map, &shard_senders, &txn_mgr);
                        batch.clear();
                    }
                }
            }
        }
    }

    /// Send GcPrune messages for a batch of dirty keys.
    fn flush_gc_batch(
        batch: &[Key],
        shard_map: &SharedShardMap,
        shard_senders: &[(ShardId, mpsc::Sender<ShardMessage>)],
        txn_mgr: &TransactionManager,
    ) {
        let horizon = txn_mgr.min_read_ts();
        let map = shard_map.load();

        for key in batch {
            let shard_id = map.route(key);
            // Direct index lookup by shard_id for O(1) dispatch instead of linear scan
            let idx = shard_id.0 as usize;
            if idx < shard_senders.len() {
                let _ = shard_senders[idx].1.try_send(ShardMessage::GcPrune {
                    key: key.clone(),
                    horizon,
                });
            }
        }
    }

    /// Get the shard handle for a given shard ID.
    pub fn shard(&self, id: ShardId) -> &ShardHandle {
        &self.shards[id.0 as usize]
    }

    /// Route a key to its shard and return the handle.
    pub fn route(&self, key: &cleis_core::Key) -> &ShardHandle {
        let map = self.shard_map.load();
        let shard_id = map.route(key);
        self.shard(shard_id)
    }

    /// Append a write operation to the WAL (if persistence is enabled).
    ///
    /// Called by the dispatch layer after each successful write. Assigns a
    /// monotonic sequence number and delegates to the storage backend.
    pub fn append_wal(
        &self,
        shard_id: ShardId,
        key: &Key,
        value: Option<&cleis_core::Value>,
        ts: cleis_core::HLCTimestamp,
        expires_at: Option<cleis_core::HLCTimestamp>,
    ) {
        if let Some(ref storage) = self.storage {
            let seq = self.wal_seq.fetch_add(1, Ordering::Relaxed);
            let op = match value {
                Some(v) => WalOp::Set {
                    key: key.clone(),
                    value: v.clone(),
                    expires_at,
                },
                None => WalOp::Delete { key: key.clone() },
            };
            let entry = WalEntry {
                seq_no: seq,
                shard_id,
                ts,
                txn_id: cleis_core::TxnId::new(0),
                op,
            };
            if let Err(e) = storage.append_wal(&entry) {
                tracing::error!(seq, shard = shard_id.0, "WAL append failed: {}", e);
            }
        }
    }

    /// Flush WAL to disk (if persistence is enabled).
    pub fn flush_wal(&self) {
        if let Some(ref storage) = self.storage
            && let Err(e) = storage.flush_wal()
        {
            tracing::error!("WAL flush failed: {}", e);
        }
    }

    /// Take a snapshot of all shards and persist them.
    ///
    /// Called during graceful shutdown and by the admin `trigger_snapshot` RPC.
    pub fn snapshot_all(&self) {
        if let Some(ref storage) = self.storage {
            let wal_seq = storage.latest_wal_seq().unwrap_or(0);
            for handle in &self.shards {
                let ts = cleis_core::HLCTimestamp::now(&self.clock);
                let entries: Vec<SnapshotEntry> = handle
                    .data
                    .iter()
                    .filter_map(|entry| {
                        let chain = entry.value();
                        let head = chain.head();
                        head.value.as_ref().map(|v| SnapshotEntry {
                            key: entry.key().clone(),
                            value: v.as_ref().clone(),
                            commit_ts: head.commit_ts,
                            expires_at: head.expires_at,
                        })
                    })
                    .collect();
                let indexes: Vec<cleis_storage::IndexMetadata> = self
                    .index_registry
                    .list_all_indexes()
                    .into_iter()
                    .map(|(collection, idx)| cleis_storage::IndexMetadata {
                        name: idx.name().to_string(),
                        namespace: collection,
                        field_path: idx.field_path().to_string(),
                        index_type: match idx.index_type() {
                            crate::index::IndexType::Hash => "hash".to_string(),
                            crate::index::IndexType::BTree => "btree".to_string(),
                            crate::index::IndexType::FullText => "fulltext".to_string(),
                        },
                    })
                    .collect();

                let snap = SnapshotData {
                    shard_id: handle.id,
                    wal_seq_no: wal_seq,
                    timestamp: ts,
                    entries,
                    indexes,
                };
                match snap.to_bytes() {
                    Ok(bytes) => {
                        if let Err(e) = storage.write_snapshot(handle.id, &bytes) {
                            tracing::warn!(
                                "Snapshot write failed for shard {}: {}",
                                handle.id.0,
                                e
                            );
                        }
                    }
                    Err(e) => {
                        tracing::warn!(
                            "Snapshot serialize failed for shard {}: {}",
                            handle.id.0,
                            e
                        );
                    }
                }
            }
            // Flush WAL to ensure snapshot is consistent
            if let Err(e) = storage.flush_wal() {
                tracing::warn!("WAL flush after snapshot failed: {}", e);
            }
            tracing::info!("Snapshot complete (all {} shards)", self.shards.len());
        }
    }
}
