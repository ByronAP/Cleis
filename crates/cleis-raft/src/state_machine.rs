//! Raft state machine for cluster metadata.
//!
//! The [`ClusterStateMachine`] is the core deterministic state machine that all
//! Raft nodes apply log entries against. It maintains the authoritative view of
//! cluster membership, shard assignments, and cluster-wide configuration.
//!
//! All methods are deterministic: given the same sequence of log entries,
//! every node produces identical state.

use cleis_core::{NodeId, ShardId};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;

use crate::types::{ClusterConfig, NodeInfo, NodeState};

/// Raft log entry types for cluster metadata changes.
///
/// Data writes never go through Raft — only cluster topology and configuration
/// changes are replicated. Each variant represents an atomic state transition.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ClusterLogEntry {
    /// A node joined the cluster. Triggers shard rebalance computation.
    NodeJoin {
        /// Unique identifier assigned to the joining node.
        node_id: NodeId,
        /// CleisBin protocol listen address.
        addr: SocketAddr,
        /// gRPC service listen address.
        grpc_addr: SocketAddr,
        /// Optional availability zone for topology-aware shard placement.
        zone: Option<String>,
    },
    /// A node left (graceful) or was evicted (after gossip failure detection).
    NodeLeave {
        /// Identifier of the departing node.
        node_id: NodeId,
    },
    /// New shard map computed after a membership change.
    ShardMapUpdate {
        /// Monotonically increasing version for shard map consistency checks.
        version: u64,
        /// Per-shard primary and replica assignments.
        assignments: HashMap<ShardId, ShardAssignment>,
    },
    /// Cluster-wide configuration change.
    ///
    /// Recognized keys: `"replication_factor"`, `"vnodes_per_node"`.
    ConfigUpdate {
        /// Configuration key to update.
        key: String,
        /// New value (parsed according to the key's expected type).
        value: String,
    },
}

/// Assignment for a single shard: primary owner plus zero or more replicas.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShardAssignment {
    /// Node responsible for serving reads and writes for this shard.
    pub primary: NodeId,
    /// Nodes holding replica copies, ordered by replication priority.
    pub replicas: Vec<NodeId>,
}

/// The Raft state machine for cluster metadata.
///
/// Applied log entries mutate cluster topology — node membership, shard
/// assignments, and configuration. This manages **only** cluster metadata;
/// data writes are never replicated through Raft.
#[derive(Serialize, Deserialize)]
pub struct ClusterStateMachine {
    /// Current cluster membership keyed by node ID.
    pub membership: HashMap<NodeId, NodeInfo>,
    /// Current shard-to-node assignment map.
    pub shard_assignments: HashMap<ShardId, ShardAssignment>,
    /// Cluster-wide configuration parameters.
    pub config: ClusterConfig,
    /// Index of the last applied Raft log entry.
    pub last_applied: u64,
    /// Monotonically increasing shard map version.
    pub shard_version: u64,
}

impl Default for ClusterStateMachine {
    fn default() -> Self {
        Self::new()
    }
}

impl ClusterStateMachine {
    /// Creates an empty state machine with default configuration.
    pub fn new() -> Self {
        ClusterStateMachine {
            membership: HashMap::new(),
            shard_assignments: HashMap::new(),
            config: ClusterConfig::default(),
            last_applied: 0,
            shard_version: 0,
        }
    }

    /// Apply a committed log entry to the state machine.
    ///
    /// The `index` must be monotonically increasing. Each entry is applied
    /// exactly once in log order, guaranteeing deterministic state across
    /// all Raft peers.
    pub fn apply(&mut self, index: u64, entry: ClusterLogEntry) {
        self.last_applied = index;

        match entry {
            ClusterLogEntry::NodeJoin {
                node_id,
                addr,
                grpc_addr,
                zone,
            } => {
                let info = NodeInfo {
                    id: node_id,
                    addr,
                    grpc_addr,
                    zone,
                    state: NodeState::Active,
                    joined_at: cleis_core::HLCTimestamp::ZERO,
                };
                self.membership.insert(node_id, info);
            }
            ClusterLogEntry::NodeLeave { node_id } => {
                if let Some(info) = self.membership.get_mut(&node_id) {
                    info.state = NodeState::Dead;
                }
            }
            ClusterLogEntry::ShardMapUpdate {
                version,
                assignments,
            } => {
                self.shard_version = version;
                // Store the full shard assignment map so nodes can query it
                self.shard_assignments = assignments;
            }
            ClusterLogEntry::ConfigUpdate { key, value } => {
                match key.as_str() {
                    "replication_factor" => {
                        if let Ok(v) = value.parse::<u8>() {
                            self.config.replication_factor = v;
                        }
                    }
                    "vnodes_per_node" => {
                        if let Ok(v) = value.parse::<usize>() {
                            self.config.vnodes_per_node = v;
                        }
                    }
                    _ => {} // Unknown config keys are silently ignored
                }
            }
        }
    }

    /// Get all active nodes.
    pub fn active_nodes(&self) -> Vec<&NodeInfo> {
        self.membership
            .values()
            .filter(|n| n.state == NodeState::Active)
            .collect()
    }

    /// Get node count.
    pub fn node_count(&self) -> usize {
        self.membership
            .values()
            .filter(|n| n.state == NodeState::Active)
            .count()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_node_join_and_leave() {
        let mut sm = ClusterStateMachine::new();

        sm.apply(
            1,
            ClusterLogEntry::NodeJoin {
                node_id: NodeId(1),
                addr: "127.0.0.1:6379".parse().unwrap(),
                grpc_addr: "127.0.0.1:6380".parse().unwrap(),
                zone: Some("us-east-1".to_string()),
            },
        );

        assert_eq!(sm.node_count(), 1);
        assert_eq!(sm.last_applied, 1);

        sm.apply(2, ClusterLogEntry::NodeLeave { node_id: NodeId(1) });

        assert_eq!(sm.node_count(), 0); // Dead nodes don't count
        assert_eq!(sm.last_applied, 2);
    }

    #[test]
    fn test_config_update() {
        let mut sm = ClusterStateMachine::new();

        sm.apply(
            1,
            ClusterLogEntry::ConfigUpdate {
                key: "replication_factor".to_string(),
                value: "3".to_string(),
            },
        );

        assert_eq!(sm.config.replication_factor, 3);
    }

    #[test]
    fn test_multiple_nodes() {
        let mut sm = ClusterStateMachine::new();

        for i in 1..=3 {
            sm.apply(
                i,
                ClusterLogEntry::NodeJoin {
                    node_id: NodeId(i),
                    addr: format!("127.0.0.1:{}", 6379 + i).parse().unwrap(),
                    grpc_addr: format!("127.0.0.1:{}", 7000 + i).parse().unwrap(),
                    zone: None,
                },
            );
        }

        assert_eq!(sm.node_count(), 3);
        assert_eq!(sm.active_nodes().len(), 3);
    }
}
