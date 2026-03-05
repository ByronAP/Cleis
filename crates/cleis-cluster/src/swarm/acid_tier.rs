use super::*;
use crate::key_lock::LockResult;
use crate::sync_proto::{CommitEntry, ReadEntry, SyncMessage, WriteIntent};
use tracing::{info, warn};

impl SwarmController {
    // ========== ACID tier (2PC) ==========

    /// Full 2PC commit for multi-key ACID transactions.
    pub async fn acid_commit(
        &self,
        txn_id: u64,
        writes: Vec<WriteIntent>,
        read_set: Vec<ReadEntry>,
        commit_ts: u64,
    ) -> SwarmResult {
        let keys: Vec<String> = writes.iter().map(|w| w.key.clone()).collect();

        // Phase 0: Acquire local locks for all keys
        let lock_result = self.locks.try_lock_multi(&keys, commit_ts, self.node_id);
        if let Err((failed_key, result)) = lock_result {
            let conflict_ts = match result {
                LockResult::Denied { conflict_ts } => conflict_ts,
                _ => 0,
            };
            warn!(
                "ACID txn {} local lock failed on key={}, conflict_ts={}",
                txn_id, failed_key, conflict_ts
            );
            return SwarmResult::Conflict { conflict_ts };
        }

        // Phase 1: Prepare — ask all peers to validate and lock
        let prepare_msg = SyncMessage::Prepare {
            txn_id,
            writes: writes.clone(),
            read_set,
            commit_ts,
        };

        let peer_count = self.mesh.peer_count().await;
        let required = self.required_quorum(peer_count);

        let result = self
            .mesh
            .broadcast_and_collect(prepare_msg, required, self.config.response_timeout)
            .await;

        if !result.quorum_met(required) {
            // Abort — release local locks
            for key in &keys {
                self.locks.release(key, self.node_id);
            }
            let abort_msg = SyncMessage::DistAbort { txn_id };
            self.mesh.broadcast(abort_msg).await;
            return SwarmResult::Unavailable {
                reachable: result.responses.len(),
                required,
            };
        }

        // Check votes
        let any_abort = result
            .responses
            .iter()
            .any(|(_, msg)| matches!(msg, SyncMessage::VoteAbort { .. }));

        if any_abort {
            // Abort — release local locks, tell peers to abort
            for key in &keys {
                self.locks.release(key, self.node_id);
            }
            let abort_msg = SyncMessage::DistAbort { txn_id };
            self.mesh.broadcast(abort_msg).await;

            let reason = result.responses.iter().find_map(|(_, msg)| {
                if let SyncMessage::VoteAbort { reason, .. } = msg {
                    Some(reason.clone())
                } else {
                    None
                }
            });
            warn!("ACID txn {} aborted: {:?}", txn_id, reason);
            return SwarmResult::Conflict {
                conflict_ts: commit_ts,
            };
        }

        // Phase 2: Commit — tell all peers to apply
        let commit_entries: Vec<CommitEntry> = writes
            .iter()
            .map(|w| CommitEntry {
                key: w.key.clone(),
                value: w.value.clone(),
                commit_ts,
                is_delete: w.is_delete,
                ttl_seconds: None,
            })
            .collect();

        let commit_msg = SyncMessage::DistCommit {
            txn_id,
            writes: commit_entries,
        };
        self.mesh.broadcast(commit_msg).await;

        // Release local locks
        for key in &keys {
            self.locks.release(key, self.node_id);
        }

        info!("ACID txn {} committed at ts={}", txn_id, commit_ts);
        SwarmResult::Ok
    }
}
