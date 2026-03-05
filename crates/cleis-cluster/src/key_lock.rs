//! Distributed per-key lock table for swarm-mode coordination.
//!
//! The [`KeyLockTable`] provides time-bounded, idempotent key locks used
//! during cross-node write coordination in swarm mode. Locks auto-expire
//! to prevent indefinite blocking from failed nodes.

use dashmap::DashMap;
use std::time::{Duration, Instant};

/// Entry for a per-key lock.
#[derive(Debug, Clone)]
pub struct LockEntry {
    /// Node that holds this lock.
    pub holder: u64,
    /// HLC timestamp of the lock (used for contention resolution).
    pub lock_ts: u64,
    /// When this lock was acquired (for expiration).
    pub acquired_at: Instant,
}

/// Result of a lock attempt.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LockResult {
    /// Lock granted.
    Granted,
    /// Lock denied — another holder has a higher timestamp.
    Denied { conflict_ts: u64 },
    /// Lock granted by evicting a lower-timestamp holder.
    Evicted { old_holder: u64, old_ts: u64 },
}

/// Concurrent per-key lock table for distributed locking.
///
/// Uses `DashMap` for lock-free concurrent access. Each key can be locked
/// independently — writes to different keys never contend.
///
/// Contention rule: **higher HLC timestamp wins**. If a new lock request
/// has a higher timestamp than the existing holder, the old holder is evicted.
pub struct KeyLockTable {
    locks: DashMap<String, LockEntry>,
}

impl KeyLockTable {
    pub fn new() -> Self {
        KeyLockTable {
            locks: DashMap::new(),
        }
    }

    /// Try to acquire a lock on a single key.
    ///
    /// - If the key is unlocked: lock is granted.
    /// - If the key is locked by the same holder: lock is granted (re-entrant).
    /// - If the key is locked by another holder with lower ts: old holder is evicted.
    /// - If the key is locked by another holder with higher ts: lock is denied.
    pub fn try_lock(&self, key: &str, lock_ts: u64, holder: u64) -> LockResult {
        use dashmap::mapref::entry::Entry;

        match self.locks.entry(key.to_string()) {
            Entry::Vacant(e) => {
                e.insert(LockEntry {
                    holder,
                    lock_ts,
                    acquired_at: Instant::now(),
                });
                LockResult::Granted
            }
            Entry::Occupied(mut e) => {
                let existing = e.get().clone();

                // Re-entrant: same holder
                if existing.holder == holder {
                    e.get_mut().lock_ts = lock_ts;
                    e.get_mut().acquired_at = Instant::now();
                    return LockResult::Granted;
                }

                // Contention: higher timestamp wins
                if lock_ts > existing.lock_ts {
                    let old_holder = existing.holder;
                    let old_ts = existing.lock_ts;
                    e.insert(LockEntry {
                        holder,
                        lock_ts,
                        acquired_at: Instant::now(),
                    });
                    LockResult::Evicted { old_holder, old_ts }
                } else {
                    LockResult::Denied {
                        conflict_ts: existing.lock_ts,
                    }
                }
            }
        }
    }

    /// Try to lock multiple keys atomically (all-or-nothing).
    ///
    /// Used by 2PC Prepare to lock all keys in a transaction.
    /// If any key fails to lock, all previously acquired locks are released.
    pub fn try_lock_multi(
        &self,
        keys: &[String],
        lock_ts: u64,
        holder: u64,
    ) -> Result<Vec<LockResult>, (String, LockResult)> {
        let mut results = Vec::with_capacity(keys.len());
        let mut locked_keys = Vec::with_capacity(keys.len());

        for key in keys {
            let result = self.try_lock(key, lock_ts, holder);
            match &result {
                LockResult::Granted | LockResult::Evicted { .. } => {
                    locked_keys.push(key.clone());
                    results.push(result);
                }
                LockResult::Denied { .. } => {
                    // Roll back all previously acquired locks
                    for locked_key in &locked_keys {
                        self.release(locked_key, holder);
                    }
                    return Err((key.clone(), result));
                }
            }
        }

        Ok(results)
    }

    /// Release a lock on a key. Only the holder can release.
    pub fn release(&self, key: &str, holder: u64) -> bool {
        if let Some(entry) = self.locks.get(key)
            && entry.holder == holder
        {
            drop(entry); // release the DashMap read guard
            self.locks.remove(key);
            return true;
        }
        false
    }

    /// Release all locks held by a specific node.
    pub fn release_all(&self, holder: u64) -> usize {
        let keys_to_release: Vec<String> = self
            .locks
            .iter()
            .filter(|entry| entry.value().holder == holder)
            .map(|entry| entry.key().clone())
            .collect();

        let count = keys_to_release.len();
        for key in keys_to_release {
            self.locks.remove(&key);
        }
        count
    }

    /// Expire and remove all locks older than `timeout`.
    ///
    /// Called periodically to garbage collect locks from crashed coordinators.
    pub fn expire_stale(&self, timeout: Duration) -> usize {
        let now = Instant::now();
        let stale_keys: Vec<String> = self
            .locks
            .iter()
            .filter(|entry| now.duration_since(entry.value().acquired_at) > timeout)
            .map(|entry| entry.key().clone())
            .collect();

        let count = stale_keys.len();
        for key in stale_keys {
            self.locks.remove(&key);
        }
        count
    }

    /// Number of currently held locks.
    pub fn lock_count(&self) -> usize {
        self.locks.len()
    }

    /// Check if a key is currently locked.
    pub fn is_locked(&self, key: &str) -> bool {
        self.locks.contains_key(key)
    }

    /// Get the lock holder for a key.
    pub fn holder(&self, key: &str) -> Option<u64> {
        self.locks.get(key).map(|e| e.holder)
    }
}

impl Default for KeyLockTable {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_lock_and_release() {
        let table = KeyLockTable::new();
        let result = table.try_lock("key1", 100, 1);
        assert_eq!(result, LockResult::Granted);
        assert!(table.is_locked("key1"));
        assert_eq!(table.holder("key1"), Some(1));

        assert!(table.release("key1", 1));
        assert!(!table.is_locked("key1"));
    }

    #[test]
    fn test_reentrant_lock() {
        let table = KeyLockTable::new();
        table.try_lock("key1", 100, 1);
        let result = table.try_lock("key1", 200, 1);
        assert_eq!(result, LockResult::Granted);
    }

    #[test]
    fn test_contention_higher_wins() {
        let table = KeyLockTable::new();
        table.try_lock("key1", 100, 1);

        // Higher timestamp evicts
        let result = table.try_lock("key1", 200, 2);
        assert_eq!(
            result,
            LockResult::Evicted {
                old_holder: 1,
                old_ts: 100,
            }
        );
        assert_eq!(table.holder("key1"), Some(2));
    }

    #[test]
    fn test_contention_lower_denied() {
        let table = KeyLockTable::new();
        table.try_lock("key1", 200, 2);

        // Lower timestamp is denied
        let result = table.try_lock("key1", 100, 1);
        assert_eq!(result, LockResult::Denied { conflict_ts: 200 });
        assert_eq!(table.holder("key1"), Some(2));
    }

    #[test]
    fn test_multi_lock_success() {
        let table = KeyLockTable::new();
        let keys = vec!["k1".into(), "k2".into(), "k3".into()];
        let result = table.try_lock_multi(&keys, 100, 1);
        assert!(result.is_ok());
        assert_eq!(table.lock_count(), 3);
    }

    #[test]
    fn test_multi_lock_rollback_on_conflict() {
        let table = KeyLockTable::new();

        // Pre-lock k2 with higher timestamp
        table.try_lock("k2", 999, 99);

        let keys = vec!["k1".into(), "k2".into(), "k3".into()];
        let result = table.try_lock_multi(&keys, 100, 1);
        assert!(result.is_err());

        // k1 should have been rolled back
        assert!(!table.is_locked("k1"));
        // k2 still held by original holder
        assert_eq!(table.holder("k2"), Some(99));
        // k3 was never locked
        assert!(!table.is_locked("k3"));
    }

    #[test]
    fn test_release_wrong_holder() {
        let table = KeyLockTable::new();
        table.try_lock("key1", 100, 1);
        assert!(!table.release("key1", 2)); // wrong holder
        assert!(table.is_locked("key1"));
    }

    #[test]
    fn test_release_all() {
        let table = KeyLockTable::new();
        table.try_lock("k1", 100, 1);
        table.try_lock("k2", 101, 1);
        table.try_lock("k3", 102, 2);

        let released = table.release_all(1);
        assert_eq!(released, 2);
        assert_eq!(table.lock_count(), 1);
        assert!(table.is_locked("k3"));
    }

    #[test]
    fn test_expire_stale() {
        let table = KeyLockTable::new();
        table.try_lock("k1", 100, 1);

        // No stale locks yet (just acquired)
        let expired = table.expire_stale(Duration::from_secs(3600));
        assert_eq!(expired, 0);

        // With zero timeout, everything is stale
        let expired = table.expire_stale(Duration::ZERO);
        assert_eq!(expired, 1);
        assert_eq!(table.lock_count(), 0);
    }

    #[test]
    fn test_independent_keys_no_contention() {
        let table = KeyLockTable::new();
        // Different keys from different holders — no contention
        assert_eq!(table.try_lock("a", 100, 1), LockResult::Granted);
        assert_eq!(table.try_lock("b", 100, 2), LockResult::Granted);
        assert_eq!(table.try_lock("c", 100, 3), LockResult::Granted);
        assert_eq!(table.lock_count(), 3);
    }
}
