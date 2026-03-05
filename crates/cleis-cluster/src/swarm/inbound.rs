use super::*;
use crate::key_lock::LockResult;
use crate::sync_proto::SyncMessage;
use tracing::{debug, info};

impl SwarmController {
    // ========== Inbound message handling ==========

    /// Handle an inbound sync message from a peer.
    ///
    /// Returns an optional response to send back.
    pub async fn on_remote_message(&self, from_node: u64, msg: SyncMessage) -> Option<SyncMessage> {
        match msg {
            SyncMessage::SyncWrite {
                key,
                value,
                commit_ts,
                ttl_seconds,
                is_delete,
                ..
            } => {
                // Apply the replicated write to the local engine
                if let Some(ref apply) = self.apply_write {
                    apply(key.clone(), value, commit_ts, ttl_seconds, is_delete);
                }
                debug!(
                    "Applied SyncWrite key={} ts={} from node {}",
                    key, commit_ts, from_node
                );
                Some(SyncMessage::SyncAck {
                    key,
                    commit_ts,
                    origin: self.node_id,
                })
            }

            SyncMessage::LockRequest {
                key,
                lock_ts,
                holder,
            } => {
                let result = self.locks.try_lock(&key, lock_ts, holder);
                let (granted, conflict_ts) = match result {
                    LockResult::Granted | LockResult::Evicted { .. } => (true, None),
                    LockResult::Denied { conflict_ts } => (false, Some(conflict_ts)),
                };
                Some(SyncMessage::LockResponse {
                    key,
                    granted,
                    conflict_ts,
                })
            }

            SyncMessage::Prepare {
                txn_id,
                writes,
                read_set,
                commit_ts,
            } => {
                // Try to lock all keys
                let keys: Vec<String> = writes.iter().map(|w| w.key.clone()).collect();
                let lock_result = self.locks.try_lock_multi(&keys, commit_ts, from_node);

                match lock_result {
                    Ok(_) => {
                        // Validate read set against local MVCC state
                        if let Some(ref validate) = self.validate_read_set {
                            let read_set_pairs: Vec<(String, u64)> = read_set
                                .iter()
                                .map(|rs| (rs.key.clone(), rs.read_ts))
                                .collect();
                            if let Err(conflict_key) = validate(&read_set_pairs) {
                                // Conflict detected — release locks and vote abort
                                self.locks.release_all(from_node);
                                return Some(SyncMessage::VoteAbort {
                                    txn_id,
                                    reason: format!("read-set conflict on key {}", conflict_key),
                                });
                            }
                        }
                        Some(SyncMessage::VoteCommit { txn_id })
                    }
                    Err((failed_key, _)) => Some(SyncMessage::VoteAbort {
                        txn_id,
                        reason: format!("key {} locked", failed_key),
                    }),
                }
            }

            SyncMessage::DistCommit { txn_id, writes } => {
                // Apply all committed writes to local engine
                if let Some(ref apply) = self.apply_write {
                    for entry in &writes {
                        apply(
                            entry.key.clone(),
                            entry.value.clone(),
                            entry.commit_ts,
                            entry.ttl_seconds,
                            entry.is_delete,
                        );
                        debug!(
                            "Applied committed write key={} ts={} from txn {}",
                            entry.key, entry.commit_ts, txn_id
                        );
                    }
                }
                // Release locks held by the remote coordinator
                self.locks.release_all(from_node);
                Some(SyncMessage::CommitAck { txn_id })
            }

            SyncMessage::DistAbort { txn_id } => {
                debug!("Aborting txn {} — releasing locks", txn_id);
                self.locks.release_all(from_node);
                None
            }

            SyncMessage::JoinRequest { node_id, addr } => {
                info!("Node {} at {} requesting to join swarm", node_id, addr);
                let peer_list = self
                    .mesh
                    .peer_addrs()
                    .await
                    .into_iter()
                    .map(|(id, sockaddr)| crate::sync_proto::PeerInfo {
                        node_id: id,
                        addr: sockaddr.to_string(),
                    })
                    .collect();
                Some(SyncMessage::JoinAccepted {
                    donor_node_id: self.node_id,
                    peer_list,
                })
            }

            _ => None,
        }
    }
}
