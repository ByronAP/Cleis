//! Immutable version chains with lock-free reads.
//!
//! Each key in the data store has a [`VersionChain`] — a singly-linked list of
//! [`Version`] nodes ordered newest-to-oldest. The chain head is stored in an
//! [`ArcSwap`](arc_swap::ArcSwap), enabling zero-lock atomic reads: any reader
//! can load the head pointer and walk the chain without acquiring a mutex.
//!
//! Writers prepend new versions at commit time via [`VersionChain::prepend()`].
//! The [`GarbageCollector`](crate::GarbageCollector) periodically prunes old
//! versions that are no longer visible to any active transaction.

use arc_swap::ArcSwap;
use cleis_core::TxnId;
use cleis_core::{HLCTimestamp, Value};
use std::sync::Arc;

/// A single immutable version in a key's history.
///
/// Versions form a singly-linked list: head (newest) → ... → tail (oldest).
/// Once created, a Version is never mutated — only the head pointer changes.
pub struct Version {
    /// The HLC timestamp at which this version was committed.
    pub commit_ts: HLCTimestamp,
    /// Which transaction wrote this version.
    pub written_by: TxnId,
    /// The value at this version. `None` = tombstone (key deleted).
    pub value: Option<Arc<Value>>,
    /// Absolute TTL expiry timestamp. `None` = no expiry.
    pub expires_at: Option<HLCTimestamp>,
    /// Pointer to the next-older version in the chain.
    pub prev: Option<Arc<Version>>,
}

/// Thread-safe wrapper for the head of a version chain.
///
/// The head is swapped atomically via `ArcSwap` on commit.
/// Readers never block — they load the head via atomic pointer load.
pub struct VersionChain {
    head: ArcSwap<Version>,
}

impl VersionChain {
    /// Create a new chain with a single initial version.
    pub fn new(version: Arc<Version>) -> Self {
        VersionChain {
            head: ArcSwap::new(version),
        }
    }

    /// Return the newest version visible at `read_ts`.
    ///
    /// Walks the chain from head toward tail. Skips expired versions
    /// (comparing `expires_at` against `read_ts` for snapshot isolation).
    /// Returns `None` if no visible version exists.
    pub fn visible_at(&self, read_ts: HLCTimestamp) -> Option<Arc<Version>> {
        let read_wall = read_ts.wall_ms();
        let mut cursor = Some(self.head.load_full());
        while let Some(v) = cursor {
            if v.commit_ts <= read_ts {
                // Check expiry against snapshot timestamp for consistent reads
                if let Some(exp) = v.expires_at
                    && exp.wall_ms() <= read_wall
                {
                    return None; // expired at this snapshot — treat as if key doesn't exist
                }
                // Tombstone — key was deleted at this snapshot
                v.value.as_ref()?;
                return Some(v);
            }
            cursor = v.prev.clone();
        }
        None // no version old enough for this snapshot
    }

    /// Prepend a new version as head.
    ///
    /// Called by `TransactionManager::commit()`. The new version's `prev`
    /// must already point to the current head.
    pub fn prepend(&self, new_head: Arc<Version>) {
        self.head.store(new_head);
    }

    /// Return the latest `commit_ts` on this chain (head's timestamp).
    pub fn latest_ts(&self) -> HLCTimestamp {
        self.head.load().commit_ts
    }

    /// Return the current head version.
    pub fn head(&self) -> Arc<Version> {
        self.head.load_full()
    }

    /// Truncate the chain at the given horizon.
    ///
    /// Finds the newest version with `commit_ts <= horizon` (the "stable" version),
    /// and drops all versions older than it by creating a truncated copy with
    /// `prev = None`. This avoids rebuilding the entire chain.
    ///
    /// Returns the number of versions pruned.
    pub fn prune(&self, horizon: HLCTimestamp) -> usize {
        let head = self.head.load_full();

        // Walk to find the stable version (newest with commit_ts <= horizon)
        // and the version just before it (to count what's after stable).
        let mut path: Vec<Arc<Version>> = Vec::new();
        let mut cursor = Some(head);
        while let Some(v) = cursor {
            path.push(v.clone());
            cursor = v.prev.clone();
        }

        // Find the stable version index
        let stable_idx = path.iter().position(|v| v.commit_ts <= horizon);
        let Some(idx) = stable_idx else {
            return 0; // No version at or below horizon
        };

        // Count versions after the stable version (these will be pruned)
        let count = path.len().saturating_sub(idx + 1);
        if count == 0 {
            return 0; // Nothing to prune
        }

        // Truncate: create a new stable version with prev=None, cutting the tail.
        // Then rebuild only head..stable with the truncated stable as the new tail.
        let stable = &path[idx];
        let truncated_stable = Arc::new(Version {
            commit_ts: stable.commit_ts,
            written_by: stable.written_by,
            value: stable.value.clone(),
            expires_at: stable.expires_at,
            prev: None, // Cut off the older versions
        });

        // Rebuild head → ... → stable with truncated stable at the end
        if idx == 0 {
            // Stable IS the head — just swap
            self.head.store(truncated_stable);
        } else {
            // Rebuild from stable toward head, linking each to its successor
            let mut tail = truncated_stable;
            for i in (0..idx).rev() {
                let v = &path[i];
                tail = Arc::new(Version {
                    commit_ts: v.commit_ts,
                    written_by: v.written_by,
                    value: v.value.clone(),
                    expires_at: v.expires_at,
                    prev: Some(tail),
                });
            }
            self.head.store(tail);
        }

        count
    }

    /// Check if this chain's head is a tombstone with no newer versions,
    /// meaning the key can be removed entirely from the data map.
    pub fn is_dead(&self, horizon: HLCTimestamp) -> bool {
        let head = self.head.load();
        head.value.is_none() && head.commit_ts <= horizon && head.prev.is_none()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cleis_core::TxnId;

    fn make_version(ts: u64, value: Option<&str>, prev: Option<Arc<Version>>) -> Arc<Version> {
        Arc::new(Version {
            commit_ts: HLCTimestamp::new(ts, 0),
            written_by: TxnId::new(1),
            value: value.map(|s| Arc::new(Value::Bytes(bytes::Bytes::from(s.to_owned())))),
            expires_at: None,
            prev,
        })
    }

    #[test]
    fn test_visible_at_latest() {
        let v1 = make_version(100, Some("v1"), None);
        let v2 = make_version(200, Some("v2"), Some(v1));
        let chain = VersionChain::new(v2);

        let read_ts = HLCTimestamp::new(200, 0);
        let vis = chain.visible_at(read_ts).unwrap();
        assert_eq!(vis.commit_ts, HLCTimestamp::new(200, 0));
    }

    #[test]
    fn test_visible_at_snapshot() {
        let v1 = make_version(100, Some("v1"), None);
        let v2 = make_version(200, Some("v2"), Some(v1));
        let chain = VersionChain::new(v2);

        // Reading at ts=150 should see v1 (committed at 100)
        let read_ts = HLCTimestamp::new(150, 0);
        let vis = chain.visible_at(read_ts).unwrap();
        assert_eq!(vis.commit_ts, HLCTimestamp::new(100, 0));
    }

    #[test]
    fn test_visible_at_tombstone() {
        let v1 = make_version(100, Some("v1"), None);
        let tombstone = Arc::new(Version {
            commit_ts: HLCTimestamp::new(200, 0),
            written_by: TxnId::new(2),
            value: None, // tombstone
            expires_at: None,
            prev: Some(v1),
        });
        let chain = VersionChain::new(tombstone);

        // At ts >= 200, key is deleted
        assert!(chain.visible_at(HLCTimestamp::new(200, 0)).is_none());
        // At ts < 200, key is still visible
        assert!(chain.visible_at(HLCTimestamp::new(150, 0)).is_some());
    }

    #[test]
    fn test_prune() {
        let v1 = make_version(100, Some("v1"), None);
        let v2 = make_version(200, Some("v2"), Some(v1));
        let v3 = make_version(300, Some("v3"), Some(v2));
        let chain = VersionChain::new(v3);

        // Prune everything below horizon=200
        let pruned = chain.prune(HLCTimestamp::new(200, 0));
        assert_eq!(pruned, 1); // v1 should be pruned

        // Head should still be readable
        assert!(chain.visible_at(HLCTimestamp::new(300, 0)).is_some());
    }
}
