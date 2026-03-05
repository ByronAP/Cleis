//! Lightweight identifier newtypes for shards and cluster nodes.
//!
//! These types are used pervasively across all Cleis crates to provide
//! type-safe identifiers that cannot be accidentally interchanged.

use serde::{Deserialize, Serialize};

/// Default number of shards in a Cleis instance.
///
/// Each shard is pinned to exactly one tokio worker thread. The shard count
/// is fixed at startup and used for consistent hash ring routing.
pub const DEFAULT_SHARD_COUNT: u16 = 1024;

/// Shard identifier. Shards are numbered from `0` to [`DEFAULT_SHARD_COUNT`]` - 1`.
///
/// Each shard is owned by exactly one tokio worker thread and processes
/// commands sequentially via its bounded `mpsc` channel.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
pub struct ShardId(pub u16);

impl std::fmt::Display for ShardId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "shard:{}", self.0)
    }
}

/// Unique node identifier within a Cleis cluster.
///
/// Assigned during node startup and registered via Raft consensus.
/// Used in SWIM gossip protocol, shard map assignments, and TxnId generation.
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
pub struct NodeId(pub u64);

impl std::fmt::Display for NodeId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "node:{}", self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashSet;

    #[test]
    fn test_shard_id_display() {
        assert_eq!(format!("{}", ShardId(0)), "shard:0");
        assert_eq!(format!("{}", ShardId(1023)), "shard:1023");
    }

    #[test]
    fn test_node_id_display() {
        assert_eq!(format!("{}", NodeId(0)), "node:0");
        assert_eq!(format!("{}", NodeId(42)), "node:42");
    }

    #[test]
    fn test_shard_id_equality_and_hash() {
        let a = ShardId(5);
        let b = ShardId(5);
        let c = ShardId(6);
        assert_eq!(a, b);
        assert_ne!(a, c);

        let mut set = HashSet::new();
        set.insert(a);
        assert!(set.contains(&b));
        assert!(!set.contains(&c));
    }

    #[test]
    fn test_node_id_equality_and_hash() {
        let a = NodeId(1);
        let b = NodeId(1);
        let c = NodeId(2);
        assert_eq!(a, b);
        assert_ne!(a, c);

        let mut set = HashSet::new();
        set.insert(a);
        assert!(set.contains(&b));
        assert!(!set.contains(&c));
    }

    #[test]
    fn test_serde_round_trip() {
        let shard = ShardId(512);
        let json = serde_json::to_string(&shard).unwrap();
        let de: ShardId = serde_json::from_str(&json).unwrap();
        assert_eq!(shard, de);

        let node = NodeId(99);
        let json = serde_json::to_string(&node).unwrap();
        let de: NodeId = serde_json::from_str(&json).unwrap();
        assert_eq!(node, de);
    }

    #[test]
    fn test_default_shard_count() {
        assert_eq!(DEFAULT_SHARD_COUNT, 1024);
    }
}
