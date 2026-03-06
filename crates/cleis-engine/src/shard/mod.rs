//! Individual shard worker: event loop, data storage, and message processing.
//!
//! Each [`Shard`] owns a partition of the keyspace and runs on a single tokio
//! task. It receives [`ShardMessage`]s via a bounded channel and
//! processes them sequentially, ensuring thread-safety without cross-shard locking.

use cleis_core::{Key, ShardId};
use cleis_mvcc::{TransactionManager, VersionChain};
use dashmap::DashMap;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use tokio::sync::mpsc;

use crate::engine::{EvictFn, ExpireFn, TtlDeleteFn};
use crate::index_registry::IndexRegistry;
use crate::message::ShardMessage;
use crate::ttl::TimingWheel;

mod data_ops;
mod gc;
mod txn_ops;

/// Per-shard metrics counters.
pub struct ShardStats {
    pub gets: AtomicU64,
    pub sets: AtomicU64,
    pub deletes: AtomicU64,
    pub txn_commits: AtomicU64,
    pub txn_aborts: AtomicU64,
    pub gc_pruned: AtomicU64,
    pub key_count: AtomicU64,
    pub memory_bytes: AtomicU64,
}

impl ShardStats {
    pub fn new() -> Self {
        ShardStats {
            gets: AtomicU64::new(0),
            sets: AtomicU64::new(0),
            deletes: AtomicU64::new(0),
            txn_commits: AtomicU64::new(0),
            txn_aborts: AtomicU64::new(0),
            gc_pruned: AtomicU64::new(0),
            key_count: AtomicU64::new(0),
            memory_bytes: AtomicU64::new(0),
        }
    }
}

impl Default for ShardStats {
    fn default() -> Self {
        Self::new()
    }
}

/// Shared data store accessible from both the shard event loop and connection tasks.
/// Uses DashMap (lock-free concurrent hashmap) to allow direct reads without
/// going through the mpsc channel, while VersionChain uses ArcSwap for
/// lock-free atomic version traversal.
pub type ShardData = Arc<DashMap<Key, Arc<VersionChain>>>;

/// One logical shard. Lives on exactly one tokio worker thread.
///
/// The data map is shared via `Arc<DashMap>` to allow lock-free reads
/// from connection tasks. Writes still go through the channel to maintain
/// single-writer ordering for version chain prepend + TTL/stats updates.
pub struct Shard {
    pub id: ShardId,
    /// Primary data store: key → version chain (shared with ShardHandle for fast reads).
    data: ShardData,
    /// Hierarchical timing wheel for TTL expiry.
    ttl_wheel: TimingWheel,
    /// Per-shard metrics.
    pub stats: Arc<ShardStats>,
    /// Shared clock reference for timestamp generation.
    clock: Arc<AtomicU64>,
    /// Transaction manager (shared across all shards).
    txn_mgr: Arc<TransactionManager>,
    /// Global memory manager for tracking and eviction.
    memory_mgr: Arc<crate::memory::MemoryManager>,
    /// LRU tracking: last access time per key (epoch ms).
    last_access: Arc<DashMap<Key, u64>>,
    /// LFU tracking: access count per key.
    access_count: Arc<DashMap<Key, u64>>,
    /// Index registry for secondary index maintenance.
    index_registry: Arc<IndexRegistry>,
    /// Optional callback to write evicted data to cold storage before removal.
    on_evict: Option<EvictFn>,
    /// Optional callback to delete expired keys from cold storage.
    on_expire: Option<ExpireFn>,
    /// Optional callback to notify LiveQuery of TTL deletions.
    on_ttl_delete: Option<TtlDeleteFn>,
}

impl Shard {
    #[allow(clippy::type_complexity, clippy::too_many_arguments)] // Shard constructor requires all subsystem references; a builder would add complexity for a single call site
    pub fn new_shared(
        id: ShardId,
        clock: Arc<AtomicU64>,
        txn_mgr: Arc<TransactionManager>,
        memory_mgr: Arc<crate::memory::MemoryManager>,
        index_registry: Arc<IndexRegistry>,
        on_evict: Option<EvictFn>,
        on_expire: Option<ExpireFn>,
        on_ttl_delete: Option<TtlDeleteFn>,
    ) -> (
        Self,
        ShardData,
        Arc<ShardStats>,
        Arc<DashMap<Key, u64>>,
        Arc<DashMap<Key, u64>>,
    ) {
        let data = Arc::new(DashMap::new());
        let stats = Arc::new(ShardStats::new());
        let last_access = Arc::new(DashMap::new());
        let access_count = Arc::new(DashMap::new());

        let shard = Shard {
            id,
            data: data.clone(),
            ttl_wheel: TimingWheel::new(),
            stats: stats.clone(),
            clock,
            txn_mgr,
            memory_mgr,
            last_access: last_access.clone(),
            access_count: access_count.clone(),
            index_registry,
            on_evict,
            on_expire,
            on_ttl_delete,
        };

        (shard, data, stats, last_access, access_count)
    }

    /// Main event loop. Processes messages in batches for throughput.
    pub async fn run(mut self, mut rx: mpsc::Receiver<ShardMessage>) {
        let mut batch: Vec<ShardMessage> = Vec::with_capacity(64);
        loop {
            // Wait for at least one message, then drain up to 64
            batch.clear();
            let n = rx.recv_many(&mut batch, 64).await;
            if n == 0 {
                break; // Channel closed
            }
            for msg in batch.drain(..) {
                self.process_message(msg);
            }
        }
    }

    /// Process a single shard message.
    #[inline]
    fn process_message(&mut self, msg: ShardMessage) {
        match msg {
            ShardMessage::Get {
                key,
                read_ts,
                reply,
            } => {
                let result = self.handle_get(&key, read_ts);
                let _ = reply.send(result);
            }
            ShardMessage::Set {
                key,
                value,
                ttl,
                reply,
            } => {
                let result = self.handle_set(key, value, ttl);
                let _ = reply.send(result);
            }
            ShardMessage::Delete { key, reply } => {
                let result = self.handle_delete(key);
                let _ = reply.send(result);
            }
            ShardMessage::Exists {
                key,
                read_ts,
                reply,
            } => {
                let exists = self.handle_exists(&key, read_ts);
                let _ = reply.send(exists);
            }
            // --- Transaction operations ---
            ShardMessage::TxnGet { txn_id, key, reply } => {
                let result = self.handle_txn_get(txn_id, &key);
                let _ = reply.send(result);
            }
            ShardMessage::TxnSet {
                txn_id,
                key,
                value,
                ttl,
                reply,
            } => {
                let result = self.handle_txn_set(txn_id, key, value, ttl);
                let _ = reply.send(result);
            }
            ShardMessage::TxnDelete { txn_id, key, reply } => {
                let result = self.handle_txn_delete(txn_id, key);
                let _ = reply.send(result);
            }
            ShardMessage::TxnCommit { txn_id, reply } => {
                let result = self.handle_txn_commit(txn_id);
                let _ = reply.send(result);
            }
            ShardMessage::TxnAbort { txn_id, reply } => {
                let result = self.handle_txn_abort(txn_id);
                let _ = reply.send(result);
            }
            // --- GC / TTL ---
            ShardMessage::GcPrune { key, horizon } => {
                self.prune_version_chain(&key, horizon);
            }
            ShardMessage::TtlTick => {
                self.handle_ttl_tick();
            }
            // --- Eviction ---
            ShardMessage::SampleKeys { count, reply } => {
                let samples = self.sample_keys(count);
                let _ = reply.send(samples);
            }
            ShardMessage::Evict { keys, reply } => {
                let freed = self.evict_keys(&keys);
                let _ = reply.send(freed);
            }
            // --- Fan-out queries ---
            ShardMessage::ScanPrefix {
                prefix,
                read_ts,
                reply,
            } => {
                let results = self.scan_prefix(&prefix, read_ts);
                let _ = reply.send(results);
            }
            // --- Swarm sync ---
            ShardMessage::SetAt {
                key,
                value,
                commit_ts,
                ttl,
                reply,
            } => {
                let result = self.handle_set_at(key, value, commit_ts, ttl);
                let _ = reply.send(result);
            }
            ShardMessage::SnapshotShard { reply } => {
                let snapshot = self.handle_snapshot();
                let _ = reply.send(snapshot);
            }
            ShardMessage::Shutdown => {
                // Will break out of the outer loop on next iteration
            }
        }
    }
}
