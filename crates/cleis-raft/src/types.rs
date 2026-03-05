//! Cluster node types and configuration for the Raft state machine.
//!
//! Defines the data structures that represent cluster topology: individual node
//! metadata ([`NodeInfo`]), node lifecycle states ([`NodeState`]), and the
//! cluster-wide configuration ([`ClusterConfig`]).

use cleis_core::{HLCTimestamp, NodeId};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;

/// Default replication factor: no replication (standalone mode).
const DEFAULT_REPLICATION_FACTOR: u8 = 0;

/// Default virtual nodes per physical node for consistent hash ring distribution.
const DEFAULT_VNODES_PER_NODE: usize = 128;

/// Total shard count matching the engine's 1024-shard architecture.
const DEFAULT_SHARD_COUNT: u16 = 1024;

/// Node states in the cluster lifecycle.
///
/// Transitions follow: `Joining -> Active -> Leaving -> Dead`.
/// A node marked [`Dead`](NodeState::Dead) is never resurrected; it must
/// rejoin with a fresh `NodeJoin` log entry.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum NodeState {
    /// Node is synchronizing state and not yet serving requests.
    Joining,
    /// Node is fully operational and serving reads/writes.
    Active,
    /// Node is draining shards before departure.
    Leaving,
    /// Node is unreachable or has been evicted. Terminal state.
    Dead,
}

/// Information about a cluster node.
///
/// Each node is identified by a unique [`NodeId`] and exposes two network
/// endpoints: one for CleisBin protocol and one for gRPC.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NodeInfo {
    /// Unique identifier for this node.
    pub id: NodeId,
    /// CleisBin protocol listen address.
    pub addr: SocketAddr,
    /// gRPC service listen address.
    pub grpc_addr: SocketAddr,
    /// Optional availability zone for topology-aware shard placement.
    pub zone: Option<String>,
    /// Current lifecycle state of this node.
    pub state: NodeState,
    /// HLC timestamp when this node first joined the cluster.
    pub joined_at: HLCTimestamp,
}

/// Cluster-wide configuration replicated via Raft.
///
/// Changes are applied through [`ClusterLogEntry::ConfigUpdate`](crate::ClusterLogEntry::ConfigUpdate).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClusterConfig {
    /// Number of replica copies per shard (0 = primary only, no replication).
    pub replication_factor: u8,
    /// Virtual nodes per physical node for consistent hashing.
    pub vnodes_per_node: usize,
    /// Total shard count. Must match the engine's shard architecture.
    pub shard_count: u16,
}

impl Default for ClusterConfig {
    fn default() -> Self {
        ClusterConfig {
            replication_factor: DEFAULT_REPLICATION_FACTOR,
            vnodes_per_node: DEFAULT_VNODES_PER_NODE,
            shard_count: DEFAULT_SHARD_COUNT,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;

    #[test]
    fn test_cluster_config_defaults() {
        let cfg = ClusterConfig::default();
        assert_eq!(cfg.replication_factor, 0);
        assert_eq!(cfg.vnodes_per_node, 128);
        assert_eq!(cfg.shard_count, 1024);
    }

    #[test]
    fn test_node_state_equality() {
        assert_eq!(NodeState::Active, NodeState::Active);
        assert_ne!(NodeState::Joining, NodeState::Dead);
        assert_ne!(NodeState::Leaving, NodeState::Active);
    }

    #[test]
    fn test_node_info_construction() {
        let info = NodeInfo {
            id: NodeId(1),
            addr: "127.0.0.1:6380".parse::<SocketAddr>().unwrap(),
            grpc_addr: "127.0.0.1:6381".parse::<SocketAddr>().unwrap(),
            zone: Some("us-east-1".into()),
            state: NodeState::Active,
            joined_at: HLCTimestamp::new(1000, 0),
        };
        assert_eq!(info.id, NodeId(1));
        assert_eq!(info.state, NodeState::Active);
        assert!(info.zone.is_some());
    }

    #[test]
    fn test_cluster_config_serde_round_trip() {
        let cfg = ClusterConfig {
            replication_factor: 3,
            vnodes_per_node: 64,
            shard_count: 512,
        };
        let json = serde_json::to_string(&cfg).unwrap();
        let de: ClusterConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(de.replication_factor, 3);
        assert_eq!(de.vnodes_per_node, 64);
        assert_eq!(de.shard_count, 512);
    }
}
