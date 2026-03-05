use super::*;
use crate::key_lock::LockResult;
use crate::sync_proto::SyncMessage;

impl SwarmController {
    // ========== Strict tier ==========

    /// Per-key locked write. Acquires distributed lock, writes, broadcasts.
    pub async fn strict_write(
        &self,
        key: String,
        value: Option<Vec<u8>>,
        commit_ts: u64,
        ttl_seconds: Option<u64>,
        is_delete: bool,
    ) -> SwarmResult {
        // Try to acquire local lock (will be validated by peers too)
        for attempt in 0..=self.config.lock_retry_count {
            let lock_result = self.locks.try_lock(&key, commit_ts, self.node_id);

            match lock_result {
                LockResult::Granted | LockResult::Evicted { .. } => {
                    // Broadcast lock request to peers
                    let lock_msg = SyncMessage::LockRequest {
                        key: key.clone(),
                        lock_ts: commit_ts,
                        holder: self.node_id,
                    };

                    let peer_count = self.mesh.peer_count().await;
                    let required = self.required_quorum(peer_count);

                    let result = self
                        .mesh
                        .broadcast_and_collect(lock_msg, required, self.config.response_timeout)
                        .await;

                    if !result.quorum_met(required) {
                        self.locks.release(&key, self.node_id);
                        return SwarmResult::Unavailable {
                            reachable: result.responses.len(),
                            required,
                        };
                    }

                    // Check if any peer denied
                    let denied = result.responses.iter().any(|(_, msg)| {
                        matches!(msg, SyncMessage::LockResponse { granted: false, .. })
                    });

                    if denied {
                        self.locks.release(&key, self.node_id);
                        if attempt < self.config.lock_retry_count {
                            tokio::time::sleep(self.config.lock_retry_backoff * (attempt + 1))
                                .await;
                            continue;
                        }
                        return SwarmResult::Conflict {
                            conflict_ts: commit_ts,
                        };
                    }

                    // Lock acquired — broadcast the write
                    let sync_msg = SyncMessage::SyncWrite {
                        key: key.clone(),
                        value,
                        commit_ts,
                        ttl_seconds,
                        origin: self.node_id,
                        is_delete,
                    };
                    self.mesh.broadcast(sync_msg).await;

                    // Release the lock
                    self.locks.release(&key, self.node_id);
                    return SwarmResult::Ok;
                }
                LockResult::Denied { conflict_ts } => {
                    if attempt < self.config.lock_retry_count {
                        tokio::time::sleep(self.config.lock_retry_backoff * (attempt + 1)).await;
                        continue;
                    }
                    return SwarmResult::Conflict { conflict_ts };
                }
            }
        }

        SwarmResult::Conflict { conflict_ts: 0 }
    }
}
