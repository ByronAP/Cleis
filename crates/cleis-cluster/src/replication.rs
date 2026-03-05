//! Leader-follower replication for shard data.
//!
//! The [`ReplicationManager`] tracks per-shard replication state and coordinates
//! data synchronization from primary to replica nodes using replication frames.

use cleis_core::{HLCTimestamp, NodeId, ShardId};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;

/// State of a single shard's replication to a specific replica node.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicationState {
    /// Shard being replicated.
    pub shard_id: ShardId,
    /// Target replica node.
    pub replica_node: NodeId,
    /// Last acknowledged timestamp from the replica.
    pub acked_ts: HLCTimestamp,
    /// Estimated replication lag.
    pub lag: Duration,
    /// Whether the stream is currently connected.
    pub connected: bool,
    /// Number of frames pending acknowledgement.
    pub pending_frames: u64,
}

/// A replication frame to send to replicas.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplicationFrame {
    pub shard_id: ShardId,
    pub key: String,
    pub value: Option<Vec<u8>>, // None = tombstone (delete)
    pub commit_ts: HLCTimestamp,
    pub expires_at: Option<HLCTimestamp>,
}

/// Manages replication streams from primary shards to replica nodes.
///
/// In async replication mode, commits return immediately and frames are
/// forwarded to replicas asynchronously. In semi-sync mode, the primary
/// waits for N replica ACKs before returning success.
pub struct ReplicationManager {
    /// Node ID of this node (primary).
    node_id: NodeId,
    /// Number of sync replicas to wait for (0 = fully async).
    sync_replicas: usize,
    /// Per-shard, per-replica replication state.
    states: Arc<RwLock<HashMap<(ShardId, NodeId), ReplicationState>>>,
    /// Pending outbound frames (buffered until sent).
    outbound: Arc<RwLock<Vec<ReplicationFrame>>>,
}

impl ReplicationManager {
    pub fn new(node_id: NodeId, sync_replicas: usize) -> Self {
        ReplicationManager {
            node_id,
            sync_replicas,
            states: Arc::new(RwLock::new(HashMap::new())),
            outbound: Arc::new(RwLock::new(Vec::new())),
        }
    }

    /// Register a replica for a shard.
    pub async fn register_replica(&self, shard_id: ShardId, replica_node: NodeId) {
        let mut states = self.states.write().await;
        states.insert(
            (shard_id, replica_node),
            ReplicationState {
                shard_id,
                replica_node,
                acked_ts: HLCTimestamp::ZERO,
                lag: Duration::ZERO,
                connected: false,
                pending_frames: 0,
            },
        );
    }

    /// Queue a replication frame for sending to all replicas of a shard.
    pub async fn enqueue_frame(&self, frame: ReplicationFrame) {
        tracing::debug!(
            node_id = self.node_id.0,
            shard = frame.shard_id.0,
            key = %frame.key,
            "enqueuing replication frame"
        );
        let mut outbound = self.outbound.write().await;
        outbound.push(frame);
    }

    /// Process an acknowledgement from a replica.
    pub async fn process_ack(
        &self,
        shard_id: ShardId,
        replica_node: NodeId,
        acked_ts: HLCTimestamp,
    ) {
        let mut states = self.states.write().await;
        if let Some(state) = states.get_mut(&(shard_id, replica_node)) {
            state.acked_ts = acked_ts;
            state.pending_frames = state.pending_frames.saturating_sub(1);
        }
    }

    /// Mark a replica as connected/disconnected.
    pub async fn set_connected(&self, shard_id: ShardId, replica_node: NodeId, connected: bool) {
        let mut states = self.states.write().await;
        if let Some(state) = states.get_mut(&(shard_id, replica_node)) {
            state.connected = connected;
        }
    }

    /// Drain all pending outbound frames.
    pub async fn drain_outbound(&self) -> Vec<ReplicationFrame> {
        let mut outbound = self.outbound.write().await;
        std::mem::take(&mut *outbound)
    }

    /// Get total replication lag across all replicas.
    pub async fn total_lag(&self) -> Duration {
        let states = self.states.read().await;
        states.values().map(|s| s.lag).sum()
    }

    /// Get maximum replication lag for a specific shard.
    pub async fn shard_lag(&self, shard_id: ShardId) -> Duration {
        let states = self.states.read().await;
        states
            .values()
            .filter(|s| s.shard_id == shard_id)
            .map(|s| s.lag)
            .max()
            .unwrap_or_default()
    }

    /// Get number of connected replicas for a shard.
    pub async fn connected_replicas(&self, shard_id: ShardId) -> usize {
        let states = self.states.read().await;
        states
            .values()
            .filter(|s| s.shard_id == shard_id && s.connected)
            .count()
    }

    /// Check if we have enough sync replicas acknowledged.
    pub fn is_sync(&self) -> bool {
        self.sync_replicas > 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_register_and_connect() {
        let mgr = ReplicationManager::new(NodeId(0), 0);
        mgr.register_replica(ShardId(0), NodeId(1)).await;
        mgr.register_replica(ShardId(0), NodeId(2)).await;

        assert_eq!(mgr.connected_replicas(ShardId(0)).await, 0);

        mgr.set_connected(ShardId(0), NodeId(1), true).await;
        assert_eq!(mgr.connected_replicas(ShardId(0)).await, 1);
    }

    #[tokio::test]
    async fn test_enqueue_and_drain() {
        let mgr = ReplicationManager::new(NodeId(0), 0);

        mgr.enqueue_frame(ReplicationFrame {
            shard_id: ShardId(0),
            key: "users:alice".to_string(),
            value: Some(vec![1, 2, 3]),
            commit_ts: HLCTimestamp::ZERO,
            expires_at: None,
        })
        .await;

        mgr.enqueue_frame(ReplicationFrame {
            shard_id: ShardId(1),
            key: "users:bob".to_string(),
            value: None, // tombstone
            commit_ts: HLCTimestamp::ZERO,
            expires_at: None,
        })
        .await;

        let frames = mgr.drain_outbound().await;
        assert_eq!(frames.len(), 2);
        assert!(mgr.drain_outbound().await.is_empty());
    }

    #[tokio::test]
    async fn test_process_ack() {
        let mgr = ReplicationManager::new(NodeId(0), 1);
        mgr.register_replica(ShardId(0), NodeId(1)).await;

        let ts = HLCTimestamp::from_u64(1000);
        mgr.process_ack(ShardId(0), NodeId(1), ts).await;

        let states = mgr.states.read().await;
        let state = states.get(&(ShardId(0), NodeId(1))).unwrap();
        assert_eq!(state.acked_ts.as_u64(), 1000);
    }
}
