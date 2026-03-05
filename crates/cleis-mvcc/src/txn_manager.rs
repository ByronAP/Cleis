//! Central transaction coordinator.
//!
//! The [`TransactionManager`] is the single source of truth for all active
//! MVCC transactions on a node. It handles transaction lifecycle (begin,
//! commit, abort), write-lock acquisition with deadlock prevention via
//! global key ordering, and background timeout reaping.

use cleis_core::{HLCTimestamp, Key, TxnError, TxnId, TxnState, Value};
use dashmap::DashMap;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

use crate::transaction::{Transaction, WriteIntent};
use crate::version::{Version, VersionChain};

/// Maximum time to wait for a per-key write lock before declaring a deadlock.
const WRITE_LOCK_TIMEOUT: Duration = Duration::from_millis(100);

/// Central coordinator for all transactions on this node.
///
/// One instance per node, shared across all shard threads via `Arc`.
/// Estimated per-entry overhead in the BTreeMap write buffer (node pointers,
/// WriteIntent struct, Arc wrapper, BTreeMap balancing metadata).
const TXN_ENTRY_OVERHEAD: usize = 64;

pub struct TransactionManager {
    /// Monotonic counter for TxnId allocation.
    /// In cluster mode, upper 16 bits are set to this node's NodeId.
    next_txn_counter: AtomicU64,
    /// HLC clock state (the last-issued timestamp).
    pub clock: AtomicU64,
    /// Active transactions. papaya for lock-free reads; mutations are rare.
    active_txns: papaya::HashMap<u64, Mutex<Transaction>>,
    /// The minimum read_ts among all active transactions.
    /// GC cannot remove versions with commit_ts >= this value.
    min_read_ts: AtomicU64,
    /// Channel to notify GC of dirty keys that may need version pruning.
    gc_notify: mpsc::UnboundedSender<Key>,
    /// Per-key write locks. Acquired at commit time, released after version chain update.
    /// Key: hash of Key's routing_key(). Value: TxnId holding the lock.
    write_locks: DashMap<u64, TxnId>,
    /// Node ID (0 for single-node, set from config in cluster mode).
    node_id: u16,
    /// Default transaction timeout.
    default_timeout: Duration,
    /// Shared counter tracking total bytes used by all transaction write buffers.
    /// Shared with MemoryManager so it can include txn memory in limit checks.
    txn_buffer_bytes: Arc<AtomicU64>,
}

impl TransactionManager {
    /// Create a new TransactionManager.
    ///
    /// Returns the manager and the GC notification receiver.
    pub fn new(
        node_id: u16,
        default_timeout: Duration,
    ) -> (Arc<Self>, mpsc::UnboundedReceiver<Key>) {
        Self::with_buffer_counter(node_id, default_timeout, Arc::new(AtomicU64::new(0)))
    }

    /// Create a new TransactionManager with an external shared buffer counter.
    ///
    /// The `txn_buffer_bytes` counter is incremented on every buffer_write and
    /// decremented on commit/abort. Share the same `Arc<AtomicU64>` with
    /// `MemoryManager` to include transaction buffers in memory limit checks.
    pub fn with_buffer_counter(
        node_id: u16,
        default_timeout: Duration,
        txn_buffer_bytes: Arc<AtomicU64>,
    ) -> (Arc<Self>, mpsc::UnboundedReceiver<Key>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let mgr = Arc::new(TransactionManager {
            next_txn_counter: AtomicU64::new(1),
            clock: AtomicU64::new(0),
            active_txns: papaya::HashMap::new(),
            min_read_ts: AtomicU64::new(u64::MAX),
            gc_notify: tx,
            write_locks: DashMap::new(),
            node_id,
            default_timeout,
            txn_buffer_bytes,
        });
        (mgr, rx)
    }

    /// Begin a new transaction. Returns the TxnId.
    pub fn begin(&self, timeout: Option<Duration>) -> TxnId {
        let counter = self.next_txn_counter.fetch_add(1, Ordering::Relaxed);
        let id = TxnId::from_parts(self.node_id, counter);
        let read_ts = HLCTimestamp::now(&self.clock);
        let txn = Transaction {
            id,
            state: TxnState::Active,
            read_ts,
            commit_ts: None,
            write_buffer: std::collections::BTreeMap::new(),
            read_set: std::collections::BTreeMap::new(),
            created_at: Instant::now(),
            timeout: timeout.unwrap_or(self.default_timeout),
        };
        self.active_txns.pin().insert(id.as_u64(), Mutex::new(txn));
        self.recalc_min_read_ts();
        id
    }

    /// Record a read for SSI tracking.
    pub fn record_read(
        &self,
        txn_id: TxnId,
        key: &Key,
        version_ts: HLCTimestamp,
    ) -> Result<(), TxnError> {
        let guard = self.active_txns.pin();
        let txn_lock = guard
            .get(&txn_id.as_u64())
            .ok_or(TxnError::NotFound(txn_id))?;
        let mut txn = txn_lock.lock();
        if txn.state != TxnState::Active {
            return Err(TxnError::AlreadyCommitted(txn_id));
        }
        txn.read_set.insert(key.clone(), version_ts);
        Ok(())
    }

    /// Buffer a write intent. No locks acquired yet.
    pub fn buffer_write(
        &self,
        txn_id: TxnId,
        key: Key,
        intent: WriteIntent,
    ) -> Result<(), TxnError> {
        let entry_bytes = Self::estimate_entry_size(&key, &intent);
        let guard = self.active_txns.pin();
        let txn_lock = guard
            .get(&txn_id.as_u64())
            .ok_or(TxnError::NotFound(txn_id))?;
        let mut txn = txn_lock.lock();
        if txn.state != TxnState::Active {
            return Err(TxnError::AlreadyCommitted(txn_id));
        }
        // If replacing an existing entry, first subtract its old size
        if let Some(old) = txn.write_buffer.get(&key) {
            let old_bytes = Self::estimate_entry_size(&key, old);
            self.txn_buffer_bytes
                .fetch_sub(old_bytes as u64, Ordering::Relaxed);
        }
        txn.write_buffer.insert(key, intent);
        self.txn_buffer_bytes
            .fetch_add(entry_bytes as u64, Ordering::Relaxed);
        Ok(())
    }

    /// Buffer a delete intent.
    pub fn buffer_delete(&self, txn_id: TxnId, key: Key) -> Result<(), TxnError> {
        self.buffer_write(
            txn_id,
            key,
            crate::WriteIntent {
                value: None,
                ttl: None,
            },
        )
    }

    /// Return the number of buffered writes in the transaction.
    pub fn len(&self, txn_id: TxnId) -> usize {
        if let Some(guard) = self.active_txns.pin().get(&txn_id.as_u64()) {
            guard.lock().write_buffer.len()
        } else {
            0
        }
    }

    /// Get the snapshot read timestamp for a transaction.
    pub fn read_ts(&self, txn_id: TxnId) -> Result<HLCTimestamp, TxnError> {
        let guard = self.active_txns.pin();
        let txn_lock = guard
            .get(&txn_id.as_u64())
            .ok_or(TxnError::NotFound(txn_id))?;
        Ok(txn_lock.lock().read_ts)
    }

    /// Read from a transaction's write buffer (read-your-own-writes).
    ///
    /// Returns `Ok(Some(value))` if the key was written in this txn,
    /// `Ok(None)` if the key is not in the write buffer (caller should
    /// read from the version chain), or `Err` if the txn is invalid.
    pub fn txn_read_buffered(
        &self,
        txn_id: TxnId,
        key: &Key,
    ) -> Result<Option<Option<Arc<Value>>>, TxnError> {
        let guard = self.active_txns.pin();
        let txn_lock = guard
            .get(&txn_id.as_u64())
            .ok_or(TxnError::NotFound(txn_id))?;
        let txn = txn_lock.lock();
        if txn.state != TxnState::Active {
            return Err(TxnError::AlreadyCommitted(txn_id));
        }
        Ok(txn.write_buffer.get(key).map(|intent| intent.value.clone()))
    }

    /// Return a snapshot (clone) of the write buffer for a transaction.
    ///
    /// Used by the dispatch layer to capture committed writes for WAL persistence.
    /// Must be called **before** `commit()`, which consumes the buffer via `std::mem::take`.
    pub fn snapshot_write_set(&self, txn_id: TxnId) -> Result<Vec<(Key, WriteIntent)>, TxnError> {
        let guard = self.active_txns.pin();
        let txn_lock = guard
            .get(&txn_id.as_u64())
            .ok_or(TxnError::NotFound(txn_id))?;
        let txn = txn_lock.lock();
        if txn.state != TxnState::Active {
            return Err(TxnError::AlreadyCommitted(txn_id));
        }
        Ok(txn
            .write_buffer
            .iter()
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }
}

static LOCK_HASHER: std::sync::LazyLock<ahash::RandomState> =
    std::sync::LazyLock::new(|| ahash::RandomState::with_seeds(0, 0, 0, 0));

impl TransactionManager {
    /// Commit a transaction.
    ///
    /// Protocol:
    /// 1. Collect all keys from write_buffer.
    /// 2. Sort keys by routing_key() to prevent deadlocks.
    /// 3. For each key, acquire write lock.
    /// 4. For each locked key, check version chain's latest_ts vs read_ts.
    /// 5. Generate commit_ts.
    /// 6. Create new Versions and prepend to chains.
    /// 7. Notify GC.
    /// 8. Release locks.
    /// 9. Mark committed, remove from active_txns.
    pub fn commit(
        &self,
        txn_id: TxnId,
        get_chain: &dyn Fn(&Key) -> Option<Arc<VersionChain>>,
        ensure_chain: &dyn Fn(&Key) -> Arc<VersionChain>,
    ) -> Result<HLCTimestamp, TxnError> {
        // Pin active_txns once for the entire commit path
        let guard = self.active_txns.pin();

        // Extract write buffer from the transaction
        let (read_ts, write_entries) = {
            let txn_lock = guard
                .get(&txn_id.as_u64())
                .ok_or(TxnError::NotFound(txn_id))?;
            let mut txn = txn_lock.lock();
            if txn.state != TxnState::Active {
                return Err(TxnError::AlreadyCommitted(txn_id));
            }
            if txn.is_expired() {
                txn.state = TxnState::Aborted;
                return Err(TxnError::Timeout(txn_id, txn.timeout));
            }
            (txn.read_ts, std::mem::take(&mut txn.write_buffer))
        };

        // Subtract buffer memory now that write_buffer is taken
        let buffer_size = Self::total_buffer_size(&write_entries);
        self.txn_buffer_bytes
            .fetch_sub(buffer_size as u64, Ordering::Relaxed);

        if write_entries.is_empty() {
            // Read-only transaction — just clean up
            self.cleanup_txn(txn_id);
            return Ok(HLCTimestamp::now(&self.clock));
        }

        // Sort keys by routing_key for global lock ordering
        let mut sorted_keys: Vec<Key> = write_entries.keys().cloned().collect();
        sorted_keys.sort();

        // Acquire write locks in sorted order
        let mut acquired_locks = Vec::new();
        let key_hashes: Vec<u64> = sorted_keys
            .iter()
            .map(|k| {
                let rk = k.routing_key();
                LOCK_HASHER.hash_one(&rk)
            })
            .collect();

        for hash in key_hashes.iter() {
            // Try to acquire lock — check if another txn holds it
            let start = Instant::now();
            loop {
                match self.write_locks.entry(*hash) {
                    dashmap::mapref::entry::Entry::Vacant(e) => {
                        e.insert(txn_id);
                        acquired_locks.push(*hash);
                        break;
                    }
                    dashmap::mapref::entry::Entry::Occupied(e) => {
                        if *e.get() == txn_id {
                            // We already hold this lock
                            break;
                        }
                        if start.elapsed() > WRITE_LOCK_TIMEOUT {
                            // Deadlock timeout — release all acquired locks and abort
                            for h in &acquired_locks {
                                self.write_locks.remove(h);
                            }
                            self.abort(txn_id)?;
                            return Err(TxnError::Deadlock(txn_id));
                        }
                        // Brief backoff to avoid CPU spinning
                        std::thread::sleep(std::time::Duration::from_millis(1));
                    }
                }
            }
        }

        // Conflict detection: check version chains
        for key in &sorted_keys {
            if let Some(chain) = get_chain(key) {
                let latest = chain.latest_ts();
                if latest > read_ts {
                    // Another transaction committed after our snapshot
                    for h in &acquired_locks {
                        self.write_locks.remove(h);
                    }
                    self.abort(txn_id)?;
                    return Err(TxnError::WriteConflict {
                        key: key.clone(),
                        conflict_ts: latest,
                    });
                }
            }
        }

        // All checks passed — generate commit_ts
        let commit_ts = HLCTimestamp::now(&self.clock);

        // Create new versions and prepend to chains
        for key in &sorted_keys {
            let intent = write_entries.get(key).unwrap();
            let chain = ensure_chain(key);
            let current_head = chain.head();

            let new_version = Arc::new(Version {
                commit_ts,
                written_by: txn_id,
                value: intent.value.clone(),
                expires_at: intent.ttl.as_ref().and_then(|t| t.expires_at),
                prev: Some(current_head),
            });

            chain.prepend(new_version);
        }

        // Release all write locks before notifying GC to minimize lock contention
        for h in &acquired_locks {
            self.write_locks.remove(h);
        }

        // Notify GC that chains were updated
        for key in &sorted_keys {
            let _ = self.gc_notify.send(key.clone());
        }

        // Mark transaction as committed
        if let Some(txn_lock) = guard.get(&txn_id.as_u64()) {
            let mut txn = txn_lock.lock();
            txn.state = TxnState::Committed;
            txn.commit_ts = Some(commit_ts);
        }

        // We can safely clean up using the same or a new guard, cleanup_txn will get its own pin
        self.cleanup_txn(txn_id);
        Ok(commit_ts)
    }

    /// Abort a transaction: discard write_buffer, release any held locks, remove from active_txns.
    pub fn abort(&self, txn_id: TxnId) -> Result<(), TxnError> {
        let guard = self.active_txns.pin();
        if let Some(txn_lock) = guard.get(&txn_id.as_u64()) {
            let mut txn = txn_lock.lock();
            txn.state = TxnState::Aborted;
            // Subtract buffer memory before clearing
            let buffer_size = Self::total_buffer_size(&txn.write_buffer);
            self.txn_buffer_bytes
                .fetch_sub(buffer_size as u64, Ordering::Relaxed);
            txn.write_buffer.clear();
        }
        // Release any write locks held by this transaction (prevents cascading deadlocks)
        self.write_locks.retain(|_hash, holder| *holder != txn_id);
        self.cleanup_txn(txn_id);
        Ok(())
    }

    /// Auto-abort transactions that exceed their timeout.
    /// Called from a background tokio task every 1 second.
    pub fn reap_expired(&self) -> Vec<TxnId> {
        let guard = self.active_txns.pin();
        let expired: Vec<TxnId> = guard
            .iter()
            .filter_map(|(_, txn_lock)| {
                let txn = txn_lock.lock();
                if txn.is_expired() { Some(txn.id) } else { None }
            })
            .collect();

        for id in &expired {
            let _ = self.abort(*id);
        }
        expired
    }

    /// Get the current min_read_ts (GC horizon).
    pub fn min_read_ts(&self) -> HLCTimestamp {
        HLCTimestamp::from_u64(self.min_read_ts.load(Ordering::Acquire))
    }

    /// Number of active transactions.
    pub fn active_count(&self) -> usize {
        self.active_txns.pin().len()
    }

    /// Current total bytes used by all transaction write buffers.
    pub fn txn_buffer_used(&self) -> u64 {
        self.txn_buffer_bytes.load(Ordering::Relaxed)
    }

    /// Estimate the memory cost of a single write-buffer entry.
    fn estimate_entry_size(key: &Key, intent: &WriteIntent) -> usize {
        let key_size = key.namespace.len() + key.raw.len();
        let value_size = intent.value.as_ref().map(|v| v.approx_size()).unwrap_or(0);
        key_size + value_size + TXN_ENTRY_OVERHEAD
    }

    /// Calculate total memory used by a write buffer.
    fn total_buffer_size(buffer: &std::collections::BTreeMap<Key, WriteIntent>) -> usize {
        buffer
            .iter()
            .map(|(k, i)| Self::estimate_entry_size(k, i))
            .sum()
    }

    fn cleanup_txn(&self, txn_id: TxnId) {
        self.active_txns.pin().remove(&txn_id.as_u64());
        self.recalc_min_read_ts();
    }

    fn recalc_min_read_ts(&self) {
        let guard = self.active_txns.pin();
        let min = guard
            .iter()
            .map(|(_, txn_lock)| txn_lock.lock().read_ts)
            .min()
            .unwrap_or(HLCTimestamp::MAX);
        self.min_read_ts.store(min.as_u64(), Ordering::Release);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cleis_core::Value;
    use std::sync::Arc;

    fn setup() -> (Arc<TransactionManager>, mpsc::UnboundedReceiver<Key>) {
        TransactionManager::new(0, Duration::from_secs(30))
    }

    #[test]
    fn test_begin_and_abort() {
        let (mgr, _rx) = setup();
        let txn_id = mgr.begin(None);
        assert_eq!(mgr.active_count(), 1);
        mgr.abort(txn_id).unwrap();
        assert_eq!(mgr.active_count(), 0);
    }

    #[test]
    fn test_buffer_write() {
        let (mgr, _rx) = setup();
        let txn_id = mgr.begin(None);
        let key = Key::parse("test:key1");
        let intent = WriteIntent {
            value: Some(Arc::new(Value::Int(42))),
            ttl: None,
        };
        mgr.buffer_write(txn_id, key, intent).unwrap();
    }

    #[test]
    fn test_commit_new_key() {
        let (mgr, _rx) = setup();
        let chains: DashMap<Key, Arc<VersionChain>> = DashMap::new();

        let txn_id = mgr.begin(None);
        let key = Key::parse("test:key1");
        let intent = WriteIntent {
            value: Some(Arc::new(Value::Int(42))),
            ttl: None,
        };
        mgr.buffer_write(txn_id, key.clone(), intent).unwrap();

        let get_chain =
            |k: &Key| -> Option<Arc<VersionChain>> { chains.get(k).map(|r| r.value().clone()) };
        let ensure_chain = |k: &Key| -> Arc<VersionChain> {
            chains
                .entry(k.clone())
                .or_insert_with(|| {
                    Arc::new(VersionChain::new(Arc::new(Version {
                        commit_ts: HLCTimestamp::ZERO,
                        written_by: TxnId::new(0),
                        value: None,
                        expires_at: None,
                        prev: None,
                    })))
                })
                .value()
                .clone()
        };

        let commit_ts = mgr.commit(txn_id, &get_chain, &ensure_chain).unwrap();
        assert!(commit_ts > HLCTimestamp::ZERO);

        // Verify the value is visible
        let chain = chains.get(&key).unwrap();
        let visible = chain.visible_at(commit_ts).unwrap();
        assert!(visible.value.is_some());
    }

    #[test]
    fn test_write_conflict() {
        let (mgr, _rx) = setup();
        let chains: DashMap<Key, Arc<VersionChain>> = DashMap::new();
        let key = Key::parse("test:conflict");

        // Setup: insert an initial version
        let initial = Arc::new(Version {
            commit_ts: HLCTimestamp::now(&mgr.clock),
            written_by: TxnId::new(0),
            value: Some(Arc::new(Value::Int(1))),
            expires_at: None,
            prev: None,
        });
        chains.insert(key.clone(), Arc::new(VersionChain::new(initial)));

        // Begin txn1, which snapshots current state
        let txn1 = mgr.begin(None);

        // Meanwhile, commit txn2 which modifies the same key
        let txn2 = mgr.begin(None);
        mgr.buffer_write(
            txn2,
            key.clone(),
            WriteIntent {
                value: Some(Arc::new(Value::Int(2))),
                ttl: None,
            },
        )
        .unwrap();

        let get_chain =
            |k: &Key| -> Option<Arc<VersionChain>> { chains.get(k).map(|r| r.value().clone()) };
        let ensure_chain =
            |k: &Key| -> Arc<VersionChain> { chains.get(k).unwrap().value().clone() };

        // txn2 commits first
        mgr.commit(txn2, &get_chain, &ensure_chain).unwrap();

        // Now txn1 tries to write to the same key — should conflict
        mgr.buffer_write(
            txn1,
            key.clone(),
            WriteIntent {
                value: Some(Arc::new(Value::Int(3))),
                ttl: None,
            },
        )
        .unwrap();

        let result = mgr.commit(txn1, &get_chain, &ensure_chain);
        assert!(matches!(result, Err(TxnError::WriteConflict { .. })));
    }

    #[test]
    fn test_abort_releases_write_locks() {
        let (mgr, _rx) = setup();
        let chains: DashMap<Key, Arc<VersionChain>> = DashMap::new();
        let key = Key::parse("test:lockme");

        // Setup: insert an initial version so commit goes through lock acquisition
        let initial = Arc::new(Version {
            commit_ts: HLCTimestamp::now(&mgr.clock),
            written_by: TxnId::new(0),
            value: Some(Arc::new(Value::Int(1))),
            expires_at: None,
            prev: None,
        });
        chains.insert(key.clone(), Arc::new(VersionChain::new(initial)));

        let get_chain =
            |k: &Key| -> Option<Arc<VersionChain>> { chains.get(k).map(|r| r.value().clone()) };
        let ensure_chain =
            |k: &Key| -> Arc<VersionChain> { chains.get(k).unwrap().value().clone() };

        // T1: begin, buffer, commit, then abort should release locks
        let t1 = mgr.begin(None);
        mgr.buffer_write(
            t1,
            key.clone(),
            WriteIntent {
                value: Some(Arc::new(Value::Int(10))),
                ttl: None,
            },
        )
        .unwrap();
        let _ = mgr.commit(t1, &get_chain, &ensure_chain).unwrap();

        // T2: should be able to acquire the same key after T1 committed (locks released in commit)
        let t2 = mgr.begin(None);
        mgr.buffer_write(
            t2,
            key.clone(),
            WriteIntent {
                value: Some(Arc::new(Value::Int(20))),
                ttl: None,
            },
        )
        .unwrap();
        let result = mgr.commit(t2, &get_chain, &ensure_chain);
        assert!(result.is_ok(), "T2 should commit after T1 released locks");

        // Now test abort path: T3 begins and we abort it, T4 should still work
        let t3 = mgr.begin(None);
        mgr.buffer_write(
            t3,
            key.clone(),
            WriteIntent {
                value: Some(Arc::new(Value::Int(30))),
                ttl: None,
            },
        )
        .unwrap();
        // Abort T3 — this must release any locks
        mgr.abort(t3).unwrap();

        // T4 should acquire the key without deadlock
        let t4 = mgr.begin(None);
        mgr.buffer_write(
            t4,
            key.clone(),
            WriteIntent {
                value: Some(Arc::new(Value::Int(40))),
                ttl: None,
            },
        )
        .unwrap();
        let result = mgr.commit(t4, &get_chain, &ensure_chain);
        assert!(
            result.is_ok(),
            "T4 should commit after T3 abort released locks"
        );
    }
}
