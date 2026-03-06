//! Swarm controller: multi-master write coordination.
//!
//! The [`SwarmController`] orchestrates distributed writes across cluster nodes.
//! It acquires distributed key locks, broadcasts write intents, collects acks
//! from replicas, and commits or aborts based on the configured sync tier
//! (ASYNC, STRICT, or ACID).

use crate::key_lock::KeyLockTable;
use crate::peer_mesh::PeerMesh;
use std::sync::Arc;
use std::time::Duration;

mod acid_tier;
mod async_tier;
mod inbound;
mod strict_tier;

/// Callback to apply a replicated write to the local engine.
/// Parameters: (key: `String`, value: `Option<Vec<u8>>`, commit_ts: `u64`, ttl_seconds: `Option<u64>`, is_delete: `bool`)
pub type ApplyWriteFn = Arc<dyn Fn(String, Option<Vec<u8>>, u64, Option<u64>, bool) + Send + Sync>;

/// Callback to validate a read set against local MVCC state.
/// Takes a list of (key, read_ts) pairs and returns Ok(()) if no conflicts,
/// or Err(conflicting_key) if a key has been written since read_ts.
pub type ValidateReadSetFn = Box<dyn Fn(&[(String, u64)]) -> Result<(), String> + Send + Sync>;

/// Configuration for the swarm controller.
#[derive(Debug, Clone)]
pub struct SwarmConfig {
    /// Default consistency tier.
    pub default_tier: SwarmTier,
    /// Lock timeout for strict/acid tiers.
    pub lock_timeout: Duration,
    /// Number of lock retries on contention.
    pub lock_retry_count: u32,
    /// Backoff between lock retries.
    pub lock_retry_backoff: Duration,
    /// Quorum size (0 = all peers).
    pub quorum_size: usize,
    /// Timeout for collecting responses from peers.
    pub response_timeout: Duration,
}

impl Default for SwarmConfig {
    fn default() -> Self {
        SwarmConfig {
            default_tier: SwarmTier::Async,
            lock_timeout: Duration::from_millis(500),
            lock_retry_count: 3,
            lock_retry_backoff: Duration::from_millis(50),
            quorum_size: 0,
            response_timeout: Duration::from_secs(5),
        }
    }
}

/// Internal tier enum matching config SyncTier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SwarmTier {
    Async,
    Strict,
    Acid,
}

/// Result of a swarm write operation.
#[derive(Debug)]
pub enum SwarmResult {
    /// Write succeeded and is synced to quorum.
    Ok,
    /// Write conflict — another node wrote the same key with higher timestamp.
    Conflict { conflict_ts: u64 },
    /// Cluster unavailable — quorum not met.
    Unavailable { reachable: usize, required: usize },
    /// Internal error.
    Error(String),
}

/// Orchestrates multi-master writes across the swarm.
///
/// Handles three consistency tiers:
/// - **Async**: write locally → broadcast → return immediately
/// - **Strict**: per-key lock → write → broadcast → wait for quorum ACK
/// - **Acid**: 2PC prepare → vote → commit/abort → quorum ACK
pub struct SwarmController {
    /// This node's ID.
    node_id: u64,
    /// QUIC peer mesh.
    mesh: Arc<PeerMesh>,
    /// Per-key lock table.
    locks: Arc<KeyLockTable>,
    /// Configuration.
    config: SwarmConfig,
    /// Callback to apply replicated writes to the local engine.
    apply_write: Option<ApplyWriteFn>,
    /// Callback to validate read sets for 2PC conflict detection.
    validate_read_set: Option<ValidateReadSetFn>,
}

impl SwarmController {
    pub fn new(node_id: u64, mesh: Arc<PeerMesh>, config: SwarmConfig) -> Self {
        SwarmController {
            node_id,
            mesh,
            locks: Arc::new(KeyLockTable::new()),
            config,
            apply_write: None,
            validate_read_set: None,
        }
    }

    /// Set the callback for applying replicated writes to the local engine.
    pub fn set_apply_write(&mut self, f: ApplyWriteFn) {
        self.apply_write = Some(f);
    }

    // ========== Utilities ==========

    /// Calculate required quorum from config and peer count.
    /// Default (quorum_size=0) uses majority: n/2 + 1, which tolerates
    /// minority failures. Set quorum_size explicitly to override.
    fn required_quorum(&self, peer_count: usize) -> usize {
        if self.config.quorum_size == 0 {
            if peer_count == 0 {
                return 0; // Single-node: no acks needed
            }
            // Majority quorum: tolerates (n-1)/2 failures
            (peer_count / 2) + 1
        } else {
            self.config.quorum_size.min(peer_count)
        }
    }

    /// Get reference to the lock table (for monitoring / expiry).
    pub fn lock_table(&self) -> &KeyLockTable {
        &self.locks
    }

    /// Get this node's ID.
    pub fn node_id(&self) -> u64 {
        self.node_id
    }

    /// Run stale lock expiration. Called periodically.
    pub fn expire_stale_locks(&self) -> usize {
        self.locks.expire_stale(self.config.lock_timeout)
    }

    /// Get the configured default sync tier.
    pub fn sync_tier(&self) -> SwarmTier {
        self.config.default_tier
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peer_mesh::PeerMesh;
    use crate::{CommitEntry, SyncMessage, WriteIntent};

    fn test_mesh() -> Arc<PeerMesh> {
        Arc::new(PeerMesh::new(1, 256, 256))
    }

    fn test_controller() -> SwarmController {
        SwarmController::new(1, test_mesh(), SwarmConfig::default())
    }

    #[tokio::test]
    async fn test_async_write() {
        let ctrl = test_controller();
        let result = ctrl
            .async_write("key1".into(), Some(vec![1, 2, 3]), 100, None, false)
            .await;
        assert!(matches!(result, SwarmResult::Ok));
    }

    #[tokio::test]
    async fn test_strict_write_no_peers() {
        // With no peers, quorum is 0 (all), so 0 responses = success
        let ctrl = test_controller();
        let result = ctrl
            .strict_write("key1".into(), Some(vec![1]), 100, None, false)
            .await;
        assert!(matches!(result, SwarmResult::Ok));
    }

    #[tokio::test]
    async fn test_acid_commit_no_peers() {
        let ctrl = test_controller();
        let writes = vec![
            WriteIntent {
                key: "k1".into(),
                value: Some(vec![1]),
                is_delete: false,
            },
            WriteIntent {
                key: "k2".into(),
                value: Some(vec![2]),
                is_delete: false,
            },
        ];
        let result = ctrl.acid_commit(42, writes, vec![], 200).await;
        assert!(matches!(result, SwarmResult::Ok));
        assert_eq!(ctrl.lock_table().lock_count(), 0); // locks released
    }

    #[tokio::test]
    async fn test_acid_local_lock_conflict() {
        let ctrl = test_controller();
        // Pre-lock k1 with higher timestamp from another node
        ctrl.lock_table().try_lock("k1", 999, 99);

        let writes = vec![WriteIntent {
            key: "k1".into(),
            value: Some(vec![1]),
            is_delete: false,
        }];
        let result = ctrl.acid_commit(42, writes, vec![], 100).await;
        assert!(matches!(result, SwarmResult::Conflict { .. }));
    }

    #[tokio::test]
    async fn test_on_remote_sync_write() {
        let ctrl = test_controller();
        let msg = SyncMessage::SyncWrite {
            key: "remote_key".into(),
            value: Some(vec![10]),
            commit_ts: 500,
            ttl_seconds: None,
            origin: 2,
            is_delete: false,
        };
        let resp = ctrl.on_remote_message(2, msg).await;
        assert!(matches!(resp, Some(SyncMessage::SyncAck { .. })));
    }

    #[tokio::test]
    async fn test_on_remote_lock_request() {
        let ctrl = test_controller();
        let msg = SyncMessage::LockRequest {
            key: "lock_key".into(),
            lock_ts: 300,
            holder: 2,
        };
        let resp = ctrl.on_remote_message(2, msg).await;
        match resp {
            Some(SyncMessage::LockResponse { granted, .. }) => assert!(granted),
            _ => panic!("Expected LockResponse"),
        }
    }

    #[tokio::test]
    async fn test_on_remote_lock_contention() {
        let ctrl = test_controller();
        // Pre-lock with higher timestamp
        ctrl.lock_table().try_lock("lock_key", 999, 99);

        let msg = SyncMessage::LockRequest {
            key: "lock_key".into(),
            lock_ts: 100,
            holder: 2,
        };
        let resp = ctrl.on_remote_message(2, msg).await;
        match resp {
            Some(SyncMessage::LockResponse {
                key: _,
                granted,
                conflict_ts,
            }) => {
                assert!(!granted);
                assert_eq!(conflict_ts, Some(999));
            }
            _ => panic!("Expected LockResponse denied"),
        }
    }

    #[tokio::test]
    async fn test_on_remote_prepare_and_commit() {
        let ctrl = test_controller();

        // Prepare
        let prep = SyncMessage::Prepare {
            txn_id: 42,
            writes: vec![WriteIntent {
                key: "k1".into(),
                value: Some(vec![1]),
                is_delete: false,
            }],
            read_set: vec![],
            commit_ts: 200,
        };
        let vote = ctrl.on_remote_message(2, prep).await;
        assert!(matches!(vote, Some(SyncMessage::VoteCommit { txn_id: 42 })));

        // Commit
        let commit = SyncMessage::DistCommit {
            txn_id: 42,
            writes: vec![CommitEntry {
                key: "k1".into(),
                value: Some(vec![1]),
                commit_ts: 200,
                is_delete: false,
                ttl_seconds: None,
            }],
        };
        let ack = ctrl.on_remote_message(2, commit).await;
        assert!(matches!(ack, Some(SyncMessage::CommitAck { txn_id: 42 })));
    }

    #[tokio::test]
    async fn test_on_remote_abort() {
        let ctrl = test_controller();

        // First prepare to acquire locks
        let prep = SyncMessage::Prepare {
            txn_id: 43,
            writes: vec![WriteIntent {
                key: "k1".into(),
                value: None,
                is_delete: true,
            }],
            read_set: vec![],
            commit_ts: 300,
        };
        ctrl.on_remote_message(2, prep).await;

        // Abort
        let abort = SyncMessage::DistAbort { txn_id: 43 };
        let resp = ctrl.on_remote_message(2, abort).await;
        assert!(resp.is_none()); // abort doesn't send a response
    }

    #[tokio::test]
    async fn test_expire_stale_locks() {
        let ctrl = test_controller();
        ctrl.lock_table().try_lock("k1", 100, 1);
        // With default 500ms timeout, just-acquired locks aren't stale
        assert_eq!(ctrl.expire_stale_locks(), 0);
    }
}
