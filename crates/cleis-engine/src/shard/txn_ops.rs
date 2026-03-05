use super::*;
use cleis_core::timestamp::HLCTimestamp;
use cleis_core::{CleisError, Key, TxnId, Value};
use cleis_mvcc::{Version, VersionChain, WriteIntent};
use std::sync::Arc;
use std::sync::atomic::Ordering;

impl Shard {
    // ===== Transaction operations =====

    /// Read a key within a transaction.
    ///
    /// Protocol:
    /// 1. Check the transaction's write buffer for uncommitted local writes.
    /// 2. If not in buffer, read from version chain at the transaction's read_ts.
    /// 3. Record the read for SSI conflict detection.
    pub(super) fn handle_txn_get(
        &mut self,
        txn_id: TxnId,
        key: &Key,
    ) -> Result<Option<Arc<Value>>, CleisError> {
        self.stats.gets.fetch_add(1, Ordering::Relaxed);
        self.touch_access(key);

        // 1. Check write buffer first (read-your-own-writes)
        match self.txn_mgr.txn_read_buffered(txn_id, key) {
            Ok(Some(buffered_value)) => {
                // Key was written in this txn — return the buffered value
                return Ok(buffered_value);
            }
            Ok(None) => {
                // Not in write buffer — fall through to version chain read
            }
            Err(e) => return Err(CleisError::Txn(e)),
        }

        // 2. Read from version chain at transaction's read_ts
        let read_ts = self.txn_mgr.read_ts(txn_id).map_err(CleisError::Txn)?;

        let result = match self.data.get(key) {
            Some(chain) => {
                let version = chain.visible_at(read_ts);
                if let Some(ref v) = version {
                    // 3. Record the read for SSI tracking
                    let _ = self.txn_mgr.record_read(txn_id, key, v.commit_ts);
                }
                version.and_then(|v| v.value.clone())
            }
            None => None,
        };

        Ok(result)
    }

    /// Buffer a write intent for a transactional SET.
    pub(super) fn handle_txn_set(
        &self,
        txn_id: TxnId,
        key: Key,
        value: Arc<Value>,
        ttl: Option<cleis_core::TtlPolicy>,
    ) -> Result<(), CleisError> {
        self.stats.sets.fetch_add(1, Ordering::Relaxed);
        let intent = WriteIntent {
            value: Some(value),
            ttl,
        };
        self.txn_mgr
            .buffer_write(txn_id, key, intent)
            .map_err(CleisError::Txn)
    }

    /// Buffer a delete tombstone for a transactional DELETE.
    pub(super) fn handle_txn_delete(&self, txn_id: TxnId, key: Key) -> Result<bool, CleisError> {
        self.stats.deletes.fetch_add(1, Ordering::Relaxed);
        let intent = WriteIntent {
            value: None,
            ttl: None,
        };
        self.txn_mgr
            .buffer_write(txn_id, key, intent)
            .map_err(CleisError::Txn)?;
        Ok(true)
    }

    /// Commit a transaction: acquire locks, validate conflicts, apply versions.
    pub(super) fn handle_txn_commit(&mut self, txn_id: TxnId) -> Result<HLCTimestamp, CleisError> {
        self.stats.txn_commits.fetch_add(1, Ordering::Relaxed);

        // Provide closures for the TransactionManager to access version chains
        let data = &self.data;

        let get_chain =
            |k: &Key| -> Option<Arc<VersionChain>> { data.get(k).map(|r| r.value().clone()) };

        let ensure_chain = |k: &Key| -> Arc<VersionChain> {
            // Use DashMap entry API to atomically get-or-insert the chain.
            // This ensures newly created chains are visible in self.data
            // immediately, preventing orphaned version chains.
            data.entry(k.clone())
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

        let commit_ts = self
            .txn_mgr
            .commit(txn_id, &get_chain, &ensure_chain)
            .map_err(CleisError::Txn)?;

        Ok(commit_ts)
    }

    /// Abort a transaction: discard write buffer, release locks.
    pub(super) fn handle_txn_abort(&self, txn_id: TxnId) -> Result<(), CleisError> {
        self.stats.txn_aborts.fetch_add(1, Ordering::Relaxed);
        self.txn_mgr.abort(txn_id).map_err(CleisError::Txn)
    }
}
