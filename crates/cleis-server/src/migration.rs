//! Shard migration controller for Cleis cluster rebalancing.
//!
//! When the Raft state machine applies a [`ShardMapUpdate`], some shards may
//! need to transfer from one node to another. The [`MigrationController`]
//! handles draining shard data to a target node and ingesting batches received
//! from a source node.

use cleis_admin::proto::cluster_v1::{
    ShardBatch, ShardEntry, cluster_internal_client::ClusterInternalClient,
};
use cleis_core::{HLCTimestamp, Key, NodeId, ShardId, Value};
use cleis_engine::Engine;
use cleis_mvcc::VersionChain;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::RwLock;
use tonic::transport::Endpoint;
use tracing::{info, warn};

/// Tracks the state of a single shard migration.
#[derive(Debug, Clone)]
pub struct MigrationState {
    /// Shard being migrated.
    pub shard_id: ShardId,
    /// Target node receiving the data.
    pub target_node: NodeId,
    /// Number of keys successfully sent/received.
    pub keys_transferred: u64,
    /// Total number of keys to transfer (estimated at start).
    pub keys_total: u64,
    /// When the migration started.
    pub started_at: Instant,
    /// Whether the migration is complete.
    pub complete: bool,
}

/// Manages shard migration during cluster rebalancing.
///
/// When the Raft shard map changes, shards may need to move between nodes.
/// This controller handles both the sender side (drain) and receiver side (ingest).
pub struct MigrationController {
    /// Engine reference for shard data access.
    engine: Arc<Engine>,
    /// Active migration tracking.
    active: Arc<RwLock<HashMap<ShardId, MigrationState>>>,
}

impl MigrationController {
    /// Create a new migration controller.
    pub fn new(engine: Arc<Engine>) -> Self {
        MigrationController {
            engine,
            active: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Ingest a batch of shard entries received from a source node.
    ///
    /// Called by the gRPC `transfer_shard` handler. Inserts keys directly
    /// into the target shard's DashMap.
    pub async fn ingest_batch(&self, batch: ShardBatch) -> bool {
        let shard_id = ShardId(batch.shard_id as u16);
        let shard_idx = shard_id.0 as usize;

        if shard_idx >= self.engine.shards.len() {
            warn!(shard = shard_id.0, "Ingest: shard index out of range");
            return false;
        }

        let handle = &self.engine.shards[shard_idx];

        // Update migration tracking
        {
            let mut active = self.active.write().await;
            let state = active.entry(shard_id).or_insert(MigrationState {
                shard_id,
                target_node: NodeId(0), // receiver doesn't know sender
                keys_transferred: 0,
                keys_total: 0,
                started_at: Instant::now(),
                complete: false,
            });
            state.keys_transferred += batch.entries.len() as u64;
        }

        // Insert entries into the shard
        for entry in &batch.entries {
            let key = Key::parse(&entry.key);
            let ts = HLCTimestamp::from_u64(entry.commit_ts);
            let value = Arc::new(Value::Bytes(bytes::Bytes::from(entry.value.clone())));
            let expires_at = entry.expires_at.map(HLCTimestamp::from_u64);

            let version = Arc::new(cleis_mvcc::Version {
                commit_ts: ts,
                written_by: cleis_core::TxnId::new(0),
                value: Some(value),
                expires_at,
                prev: None,
            });
            handle
                .data
                .insert(key, Arc::new(VersionChain::new(version)));
        }

        // Mark complete if this is the last batch
        if batch.is_last {
            let mut active = self.active.write().await;
            if let Some(state) = active.get_mut(&shard_id) {
                state.complete = true;
                info!(
                    shard = shard_id.0,
                    keys = state.keys_transferred,
                    elapsed_ms = state.started_at.elapsed().as_millis() as u64,
                    "Shard migration ingest complete"
                );
            }
        }

        true
    }

    /// Drain all data from a local shard and stream it to a target node.
    ///
    /// Called when the Raft shard map assigns a shard to a different node.
    pub async fn drain_shard(
        &self,
        shard_id: ShardId,
        target_node: NodeId,
        target_addr: &str,
    ) -> Result<(), String> {
        let shard_idx = shard_id.0 as usize;
        if shard_idx >= self.engine.shards.len() {
            return Err(format!("Shard {} out of range", shard_id.0));
        }

        let handle = &self.engine.shards[shard_idx];
        let key_count = handle.data.len() as u64;

        // Track the migration
        {
            let mut active = self.active.write().await;
            active.insert(
                shard_id,
                MigrationState {
                    shard_id,
                    target_node,
                    keys_transferred: 0,
                    keys_total: key_count,
                    started_at: Instant::now(),
                    complete: false,
                },
            );
        }

        info!(
            shard = shard_id.0,
            target = target_node.0,
            keys = key_count,
            "Starting shard drain"
        );

        // Connect to target node
        let endpoint = Endpoint::from_shared(format!("http://{}", target_addr))
            .map_err(|e| format!("Invalid endpoint: {}", e))?;
        let channel = endpoint
            .connect()
            .await
            .map_err(|e| format!("Connection failed: {}", e))?;
        let mut client = ClusterInternalClient::new(channel);

        // Stream data in batches of 1000
        const BATCH_SIZE: usize = 1000;
        let mut batch_entries = Vec::with_capacity(BATCH_SIZE);
        let mut keys_sent: u64 = 0;
        let total_keys = handle.data.len();

        for (idx, entry) in handle.data.iter().enumerate() {
            let key = entry.key();
            let chain = entry.value();
            let head = chain.head();

            if let Some(ref value) = head.value {
                let value_bytes: Vec<u8> = match value.as_ref() {
                    Value::Bytes(b) => b.to_vec(),
                    other => rmp_serde::to_vec(other).unwrap_or_default(),
                };

                batch_entries.push(ShardEntry {
                    key: key.to_string(),
                    value: value_bytes,
                    commit_ts: head.commit_ts.as_u64(),
                    expires_at: head.expires_at.map(|ts| ts.as_u64()),
                });
            }

            let is_last_entry = idx + 1 >= total_keys;
            if batch_entries.len() >= BATCH_SIZE || is_last_entry {
                let is_last = is_last_entry;
                let batch = ShardBatch {
                    shard_id: shard_id.0 as u32,
                    entries: std::mem::take(&mut batch_entries),
                    is_last,
                };

                keys_sent += batch.entries.len() as u64;

                // For now, use unary call (the proto says streaming, but we batch manually)
                // In production, this would use a streaming client
                let stream = tokio_stream::once(batch);
                match client.transfer_shard(tonic::Request::new(stream)).await {
                    Ok(resp) => {
                        if !resp.into_inner().ok {
                            return Err("Target rejected shard batch".to_string());
                        }
                    }
                    Err(e) => {
                        return Err(format!("Transfer RPC failed: {}", e));
                    }
                }

                // Update progress
                {
                    let mut active = self.active.write().await;
                    if let Some(state) = active.get_mut(&shard_id) {
                        state.keys_transferred = keys_sent;
                    }
                }
            }
        }

        // Mark complete
        {
            let mut active = self.active.write().await;
            if let Some(state) = active.get_mut(&shard_id) {
                state.complete = true;
                info!(
                    shard = shard_id.0,
                    keys = keys_sent,
                    elapsed_ms = state.started_at.elapsed().as_millis() as u64,
                    "Shard drain complete"
                );
            }
        }

        // Remove drained keys from local shard
        handle.data.clear();

        Ok(())
    }

    /// Get all active migrations for monitoring.
    pub async fn active_migrations(&self) -> Vec<MigrationState> {
        let active = self.active.read().await;
        active.values().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_ingest_batch() {
        let engine = Engine::start(cleis_engine::engine::EngineConfig {
            shard_count: 4,
            ..Default::default()
        });
        let engine = Arc::new(engine);
        let ctrl = MigrationController::new(engine.clone());

        // Ingest a batch into shard 0
        let batch = ShardBatch {
            shard_id: 0,
            entries: vec![
                ShardEntry {
                    key: "users:alice".to_string(),
                    value: b"hello".to_vec(),
                    commit_ts: 1000,
                    expires_at: None,
                },
                ShardEntry {
                    key: "users:bob".to_string(),
                    value: b"world".to_vec(),
                    commit_ts: 2000,
                    expires_at: None,
                },
            ],
            is_last: true,
        };

        let ok = ctrl.ingest_batch(batch).await;
        assert!(ok);

        // Verify keys are in the shard
        let key_alice = Key::parse("users:alice");
        let key_bob = Key::parse("users:bob");
        assert!(engine.shards[0].data.contains_key(&key_alice));
        assert!(engine.shards[0].data.contains_key(&key_bob));

        // Check migration state
        let migrations = ctrl.active_migrations().await;
        assert_eq!(migrations.len(), 1);
        assert!(migrations[0].complete);
        assert_eq!(migrations[0].keys_transferred, 2);
    }

    #[tokio::test]
    async fn test_migration_tracking() {
        let engine = Engine::start(cleis_engine::engine::EngineConfig {
            shard_count: 4,
            ..Default::default()
        });
        let engine = Arc::new(engine);
        let ctrl = MigrationController::new(engine.clone());

        // Ingest first batch (not last)
        let batch1 = ShardBatch {
            shard_id: 1,
            entries: vec![ShardEntry {
                key: "k1".to_string(),
                value: b"v1".to_vec(),
                commit_ts: 100,
                expires_at: None,
            }],
            is_last: false,
        };
        ctrl.ingest_batch(batch1).await;

        let migrations = ctrl.active_migrations().await;
        assert_eq!(migrations.len(), 1);
        assert!(!migrations[0].complete);
        assert_eq!(migrations[0].keys_transferred, 1);

        // Ingest final batch
        let batch2 = ShardBatch {
            shard_id: 1,
            entries: vec![ShardEntry {
                key: "k2".to_string(),
                value: b"v2".to_vec(),
                commit_ts: 200,
                expires_at: None,
            }],
            is_last: true,
        };
        ctrl.ingest_batch(batch2).await;

        let migrations = ctrl.active_migrations().await;
        assert!(migrations[0].complete);
        assert_eq!(migrations[0].keys_transferred, 2);
    }
}
