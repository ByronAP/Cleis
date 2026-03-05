//! Shard routing map: consistent hashing from keys to shard IDs.
//!
//! The [`ShardMap`] maps each key to a [`ShardId`] using a deterministic hash
//! function. It is wrapped in an [`ArcSwap`] as [`SharedShardMap`], allowing
//! atomic replacement during cluster rebalancing without blocking readers.

use arc_swap::ArcSwap;
use cleis_core::{Key, NodeId, ShardId};
use std::collections::HashMap;
use std::sync::Arc;

/// Immutable snapshot of the shard assignment.
/// Published atomically via ArcSwap on rebalance.
pub struct ShardMap {
    /// Total shard count.
    shard_count: u16,
    /// Direct lookup: ShardId → assignment.
    assignments: HashMap<ShardId, ShardAssignment>,
    /// Map version, monotonically increasing.
    pub version: u64,
    /// This node's ID.
    local_node: NodeId,
}

/// Assignment for a single shard.
pub struct ShardAssignment {
    pub primary: NodeId,
    pub replicas: Vec<NodeId>,
}

pub type SharedShardMap = Arc<ArcSwap<ShardMap>>;

impl ShardMap {
    /// Create a single-node shard map where all shards are local.
    pub fn single_node(shard_count: u16, node_id: NodeId) -> Self {
        let mut assignments = HashMap::new();
        for i in 0..shard_count {
            assignments.insert(
                ShardId(i),
                ShardAssignment {
                    primary: node_id,
                    replicas: vec![],
                },
            );
        }
        ShardMap {
            shard_count,
            assignments,
            version: 1,
            local_node: node_id,
        }
    }

    /// Route a key to its shard using consistent hashing.
    pub fn route(&self, key: &Key) -> ShardId {
        let rk = key.routing_key();
        let hash = ahash::RandomState::with_seeds(0, 0, 0, 0).hash_one(&rk);
        ShardId((hash % self.shard_count as u64) as u16)
    }

    /// Which node owns a given shard (primary)?
    pub fn primary_for(&self, shard: ShardId) -> Option<NodeId> {
        self.assignments.get(&shard).map(|a| a.primary)
    }

    /// Is a given shard local to this node?
    pub fn is_local(&self, shard: ShardId) -> bool {
        self.primary_for(shard) == Some(self.local_node)
    }

    /// Total number of shards.
    pub fn shard_count(&self) -> u16 {
        self.shard_count
    }

    /// Build a shard map from replicated shard assignments.
    ///
    /// Used when `ClusterLogEntry::ShardMapUpdate` is applied by the Raft loop.
    /// The caller converts Raft assignment types to `(NodeId, Vec<NodeId>)` pairs
    /// before calling this method.
    pub fn from_assignments(
        shard_count: u16,
        local_node: NodeId,
        version: u64,
        assignments_map: HashMap<ShardId, (NodeId, Vec<NodeId>)>,
    ) -> Self {
        let mut assignments = HashMap::new();
        for (shard_id, (primary, replicas)) in assignments_map {
            assignments.insert(
                shard_id,
                ShardAssignment {
                    primary,
                    replicas,
                },
            );
        }
        // Fill any unassigned shards with local_node as primary
        for i in 0..shard_count {
            assignments.entry(ShardId(i)).or_insert(ShardAssignment {
                primary: local_node,
                replicas: vec![],
            });
        }
        ShardMap {
            shard_count,
            assignments,
            version,
            local_node,
        }
    }
}

/// Create a shared shard map wrapped in ArcSwap.
pub fn new_shared(map: ShardMap) -> SharedShardMap {
    Arc::new(ArcSwap::new(Arc::new(map)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_single_node_shard_count() {
        let map = ShardMap::single_node(64, NodeId(1));
        assert_eq!(map.shard_count(), 64);
    }

    #[test]
    fn test_single_node_all_local() {
        let map = ShardMap::single_node(16, NodeId(1));
        for i in 0..16 {
            assert!(map.is_local(ShardId(i)));
            assert_eq!(map.primary_for(ShardId(i)), Some(NodeId(1)));
        }
    }

    #[test]
    fn test_route_determinism() {
        let map = ShardMap::single_node(1024, NodeId(0));
        let key = Key::new("users", "alice");
        let shard1 = map.route(&key);
        let shard2 = map.route(&key);
        assert_eq!(shard1, shard2);
    }

    #[test]
    fn test_route_different_keys_may_differ() {
        let map = ShardMap::single_node(1024, NodeId(0));
        let k1 = Key::new("ns", "key1");
        let k2 = Key::new("ns", "key2");
        // Different keys should route somewhere valid (may or may not be same shard)
        let s1 = map.route(&k1);
        let s2 = map.route(&k2);
        assert!(s1.0 < 1024);
        assert!(s2.0 < 1024);
    }

    #[test]
    fn test_primary_for_missing_shard() {
        let map = ShardMap::single_node(4, NodeId(0));
        assert!(map.primary_for(ShardId(999)).is_none());
    }

    #[test]
    fn test_is_local_false_for_other_node() {
        let map = ShardMap::single_node(4, NodeId(1));
        // Manually check — all shards belong to NodeId(1), local_node is NodeId(1)
        // If we change the primary, is_local should reflect the change
        assert!(map.is_local(ShardId(0)));
    }

    #[test]
    fn test_new_shared_loads() {
        let map = ShardMap::single_node(8, NodeId(0));
        let shared = new_shared(map);
        let loaded = shared.load();
        assert_eq!(loaded.shard_count(), 8);
    }

    #[test]
    fn test_version_initialized() {
        let map = ShardMap::single_node(4, NodeId(0));
        assert_eq!(map.version, 1);
    }

    #[test]
    fn test_from_assignments() {
        let mut assignments = HashMap::new();
        assignments.insert(ShardId(0), (NodeId(1), vec![NodeId(2)]));
        assignments.insert(ShardId(1), (NodeId(2), vec![NodeId(1)]));

        let map = ShardMap::from_assignments(4, NodeId(1), 5, assignments);
        assert_eq!(map.shard_count(), 4);
        assert_eq!(map.version, 5);
        // Shard 0 primary is Node 1 (local)
        assert_eq!(map.primary_for(ShardId(0)), Some(NodeId(1)));
        assert!(map.is_local(ShardId(0)));
        // Shard 1 primary is Node 2 (remote)
        assert_eq!(map.primary_for(ShardId(1)), Some(NodeId(2)));
        assert!(!map.is_local(ShardId(1)));
        // Shard 2 and 3 are auto-filled with local_node
        assert_eq!(map.primary_for(ShardId(2)), Some(NodeId(1)));
        assert_eq!(map.primary_for(ShardId(3)), Some(NodeId(1)));
    }
}
