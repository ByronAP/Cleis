//! Shard message types and channel handles.
//!
//! Defines [`ShardMessage`] — the async command envelope routed from the
//! dispatcher to individual shard workers — and [`ShardHandle`] which holds
//! the sender half of a shard's bounded channel plus its shared data.

use cleis_core::{CleisError, HLCTimestamp, Key, ShardId, TxnId, Value};
use cleis_mvcc::{Version, VersionChain};
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use tokio::sync::oneshot;

use crate::shard::ShardData;

/// Messages sent to a shard's event loop via bounded mpsc channel.
pub enum ShardMessage {
    // === Data operations ===
    Get {
        key: Key,
        read_ts: HLCTimestamp,
        reply: oneshot::Sender<Result<Option<Arc<Value>>, CleisError>>,
    },
    Set {
        key: Key,
        value: Arc<Value>,
        ttl: Option<cleis_core::TtlPolicy>,
        reply: oneshot::Sender<Result<(), CleisError>>,
    },
    Delete {
        key: Key,
        reply: oneshot::Sender<Result<bool, CleisError>>,
    },
    Exists {
        key: Key,
        read_ts: HLCTimestamp,
        reply: oneshot::Sender<bool>,
    },

    // === Transaction operations ===
    /// Read a key within a transaction (checks write buffer first, then version chain).
    TxnGet {
        txn_id: TxnId,
        key: Key,
        reply: oneshot::Sender<Result<Option<Arc<Value>>, CleisError>>,
    },
    /// Buffer a write intent for a transactional SET.
    TxnSet {
        txn_id: TxnId,
        key: Key,
        value: Arc<Value>,
        ttl: Option<cleis_core::TtlPolicy>,
        reply: oneshot::Sender<Result<(), CleisError>>,
    },
    /// Buffer a delete tombstone for a transactional DELETE.
    TxnDelete {
        txn_id: TxnId,
        key: Key,
        reply: oneshot::Sender<Result<bool, CleisError>>,
    },
    /// Commit a transaction on this shard: acquire locks, validate, apply.
    TxnCommit {
        txn_id: TxnId,
        reply: oneshot::Sender<Result<HLCTimestamp, CleisError>>,
    },
    /// Abort a transaction: discard write buffer, release locks.
    TxnAbort {
        txn_id: TxnId,
        reply: oneshot::Sender<Result<(), CleisError>>,
    },

    // === GC ===
    GcPrune {
        key: Key,
        horizon: HLCTimestamp,
    },

    // === TTL ===
    TtlTick,

    // === Eviction ===
    /// Sample random keys for eviction selection.
    SampleKeys {
        count: usize,
        reply: oneshot::Sender<Vec<(Key, u64)>>, // (key, last_access_epoch_ms)
    },
    /// Evict specific keys.
    Evict {
        keys: Vec<Key>,
        reply: oneshot::Sender<u64>, // bytes freed
    },

    // === Fan-out queries ===
    /// Scan all keys matching a prefix within this shard.
    ScanPrefix {
        prefix: String,
        read_ts: HLCTimestamp,
        reply: oneshot::Sender<Vec<(Key, Value)>>,
    },

    // === Swarm sync ===
    /// Write a version at a specific timestamp (for applying remote writes in swarm mode).
    SetAt {
        key: Key,
        value: Arc<Value>,
        commit_ts: HLCTimestamp,
        ttl: Option<cleis_core::TtlPolicy>,
        reply: oneshot::Sender<Result<(), CleisError>>,
    },
    /// Dump all key-value pairs for bootstrap snapshot.
    SnapshotShard {
        reply: oneshot::Sender<Vec<(Key, Value, HLCTimestamp)>>,
    },

    // === Shutdown ===
    Shutdown,
}

/// Handle to a shard's message channel.
pub struct ShardHandle {
    pub id: ShardId,
    pub sender: tokio::sync::mpsc::Sender<ShardMessage>,
    /// Shared data store for channel-bypass fast reads/writes.
    pub data: ShardData,
    /// Shared clock for HLC timestamp generation.
    pub clock: Arc<AtomicU64>,
    /// Shared stats for tracking fast path operations.
    pub stats: Arc<crate::shard::ShardStats>,
    /// Global memory manager for fast path tracking.
    pub memory_mgr: Arc<crate::memory::MemoryManager>,
    /// LRU tracking (shared with shard).
    pub last_access: Arc<dashmap::DashMap<Key, u64>>,
    /// LFU tracking (shared with shard).
    pub access_count: Arc<dashmap::DashMap<Key, u64>>,
}

impl ShardHandle {
    /// Fast-path GET: reads directly from DashMap without going through the mpsc channel.
    ///
    /// This is safe because VersionChain uses ArcSwap (lock-free atomic reads),
    /// and DashMap provides concurrent read access. Skips LRU tracking and
    /// TTL refresh for maximum throughput.
    #[inline]
    pub fn fast_get(
        &self,
        key: &Key,
        read_ts: HLCTimestamp,
    ) -> Result<Option<Arc<Value>>, CleisError> {
        match self.data.get(key) {
            Some(chain) => {
                let version = chain.visible_at(read_ts);
                Ok(version.and_then(|v| v.value.clone()))
            }
            None => Ok(None),
        }
    }

    /// Fast-path SET: writes directly to DashMap without going through the mpsc channel.
    ///
    /// This is safe because:
    /// - DashMap provides fine-grained per-bucket locking for concurrent writes
    /// - VersionChain.prepend() uses ArcSwap::store() which is atomic
    /// - Memory tracking and LRU/LFU are now updated via shared Arc structures
    ///
    /// For TTL-bearing keys, falls back to the channel path where the shard
    /// task manages the timing wheel.
    #[inline]
    pub fn fast_set(&self, key: Key, value: Arc<Value>) -> Result<(), CleisError> {
        self.stats
            .sets
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let ts = HLCTimestamp::now(&self.clock);

        // Compute memory delta
        const VERSION_OVERHEAD: usize = 80;
        let new_size = std::mem::size_of::<Version>() + VERSION_OVERHEAD + value.approx_size();

        match self.data.get(&key) {
            Some(chain) => {
                // Overwrite: get old value size to compute NET memory change
                let old_head = chain.head();
                let old_size = std::mem::size_of::<Version>()
                    + VERSION_OVERHEAD
                    + old_head.value.as_ref().map_or(0, |v| v.approx_size());
                let version = Arc::new(Version {
                    commit_ts: ts,
                    written_by: TxnId::new(0),
                    value: Some(value),
                    expires_at: None,
                    prev: None, // Drop old chain immediately — no snapshot reads for non-txn writes
                });
                chain.prepend(version);
                // Net memory change: new version minus old version
                if new_size > old_size {
                    self.stats.memory_bytes.fetch_add(
                        (new_size - old_size) as u64,
                        std::sync::atomic::Ordering::Relaxed,
                    );
                } else {
                    self.stats.memory_bytes.fetch_sub(
                        (old_size - new_size) as u64,
                        std::sync::atomic::Ordering::Relaxed,
                    );
                }
                // Adjust the global reservation: dispatch reserved new_size, but we freed old_size
                self.memory_mgr.track_free(old_size as u64);
            }
            None => {
                let version = Arc::new(Version {
                    commit_ts: ts,
                    written_by: TxnId::new(0),
                    value: Some(value),
                    expires_at: None,
                    prev: None,
                });
                self.data
                    .insert(key.clone(), Arc::new(VersionChain::new(version)));
                self.stats
                    .key_count
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                // New key: full allocation
                self.stats
                    .memory_bytes
                    .fetch_add(new_size as u64, std::sync::atomic::Ordering::Relaxed);
            }
        }

        // Track access (LRU/LFU)
        let epoch = cleis_core::timestamp::system_time_ms();
        self.last_access.insert(key.clone(), epoch);
        self.access_count
            .entry(key)
            .and_modify(|c| *c += 1)
            .or_insert(1);

        Ok(())
    }
    /// Send a message using try_send (sync fast path), falling back to send().await.
    #[inline]
    async fn send_msg(&self, msg: ShardMessage) -> Result<(), CleisError> {
        match self.sender.try_send(msg) {
            Ok(()) => Ok(()),
            Err(tokio::sync::mpsc::error::TrySendError::Full(msg)) => {
                self.sender.send(msg).await.map_err(|_| {
                    CleisError::Cluster(cleis_core::ClusterError::ShardOrphaned(self.id))
                })
            }
            Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => Err(CleisError::Cluster(
                cleis_core::ClusterError::ShardOrphaned(self.id),
            )),
        }
    }

    /// Send a Get request to this shard.
    pub async fn get(
        &self,
        key: Key,
        read_ts: HLCTimestamp,
    ) -> Result<Option<Arc<Value>>, CleisError> {
        let (tx, rx) = oneshot::channel();
        self.send_msg(ShardMessage::Get {
            key,
            read_ts,
            reply: tx,
        })
        .await?;
        rx.await
            .map_err(|_| CleisError::Cluster(cleis_core::ClusterError::ShardOrphaned(self.id)))?
    }

    /// Send a Set request to this shard.
    pub async fn set(
        &self,
        key: Key,
        value: Arc<Value>,
        ttl: Option<cleis_core::TtlPolicy>,
    ) -> Result<(), CleisError> {
        let (tx, rx) = oneshot::channel();
        self.send_msg(ShardMessage::Set {
            key,
            value,
            ttl,
            reply: tx,
        })
        .await?;
        rx.await
            .map_err(|_| CleisError::Cluster(cleis_core::ClusterError::ShardOrphaned(self.id)))?
    }

    /// Send a Delete request to this shard.
    pub async fn delete(&self, key: Key) -> Result<bool, CleisError> {
        let (tx, rx) = oneshot::channel();
        self.send_msg(ShardMessage::Delete { key, reply: tx })
            .await?;
        rx.await
            .map_err(|_| CleisError::Cluster(cleis_core::ClusterError::ShardOrphaned(self.id)))?
    }

    /// Send an Exists request to this shard.
    pub async fn exists(&self, key: Key, read_ts: HLCTimestamp) -> Result<bool, CleisError> {
        let (tx, rx) = oneshot::channel();
        self.send_msg(ShardMessage::Exists {
            key,
            read_ts,
            reply: tx,
        })
        .await?;
        rx.await
            .map_err(|_| CleisError::Cluster(cleis_core::ClusterError::ShardOrphaned(self.id)))
    }

    /// Send a TxnGet request to this shard.
    pub async fn txn_get(&self, txn_id: TxnId, key: Key) -> Result<Option<Arc<Value>>, CleisError> {
        let (tx, rx) = oneshot::channel();
        self.send_msg(ShardMessage::TxnGet {
            txn_id,
            key,
            reply: tx,
        })
        .await?;
        rx.await
            .map_err(|_| CleisError::Cluster(cleis_core::ClusterError::ShardOrphaned(self.id)))?
    }

    /// Send a TxnSet request to this shard.
    pub async fn txn_set(
        &self,
        txn_id: TxnId,
        key: Key,
        value: Arc<Value>,
        ttl: Option<cleis_core::TtlPolicy>,
    ) -> Result<(), CleisError> {
        let (tx, rx) = oneshot::channel();
        self.send_msg(ShardMessage::TxnSet {
            txn_id,
            key,
            value,
            ttl,
            reply: tx,
        })
        .await?;
        rx.await
            .map_err(|_| CleisError::Cluster(cleis_core::ClusterError::ShardOrphaned(self.id)))?
    }

    /// Send a TxnDelete request to this shard.
    pub async fn txn_delete(&self, txn_id: TxnId, key: Key) -> Result<bool, CleisError> {
        let (tx, rx) = oneshot::channel();
        self.send_msg(ShardMessage::TxnDelete {
            txn_id,
            key,
            reply: tx,
        })
        .await?;
        rx.await
            .map_err(|_| CleisError::Cluster(cleis_core::ClusterError::ShardOrphaned(self.id)))?
    }

    /// Send a TxnCommit request to this shard.
    pub async fn txn_commit(&self, txn_id: TxnId) -> Result<HLCTimestamp, CleisError> {
        let (tx, rx) = oneshot::channel();
        self.send_msg(ShardMessage::TxnCommit { txn_id, reply: tx })
            .await?;
        rx.await
            .map_err(|_| CleisError::Cluster(cleis_core::ClusterError::ShardOrphaned(self.id)))?
    }

    /// Send a TxnAbort request to this shard.
    pub async fn txn_abort(&self, txn_id: TxnId) -> Result<(), CleisError> {
        let (tx, rx) = oneshot::channel();
        self.send_msg(ShardMessage::TxnAbort { txn_id, reply: tx })
            .await?;
        rx.await
            .map_err(|_| CleisError::Cluster(cleis_core::ClusterError::ShardOrphaned(self.id)))?
    }

    /// Write a version at a specific HLC timestamp (swarm sync).
    pub async fn set_at(
        &self,
        key: Key,
        value: Arc<Value>,
        commit_ts: HLCTimestamp,
        ttl: Option<cleis_core::TtlPolicy>,
    ) -> Result<(), CleisError> {
        let (tx, rx) = oneshot::channel();
        self.send_msg(ShardMessage::SetAt {
            key,
            value,
            commit_ts,
            ttl,
            reply: tx,
        })
        .await?;
        rx.await
            .map_err(|_| CleisError::Cluster(cleis_core::ClusterError::ShardOrphaned(self.id)))?
    }

    /// Dump all key-value-timestamp triples from this shard (bootstrap snapshot).
    pub async fn snapshot(&self) -> Result<Vec<(Key, Value, HLCTimestamp)>, CleisError> {
        let (tx, rx) = oneshot::channel();
        self.send_msg(ShardMessage::SnapshotShard { reply: tx })
            .await?;
        rx.await
            .map_err(|_| CleisError::Cluster(cleis_core::ClusterError::ShardOrphaned(self.id)))
    }
}
