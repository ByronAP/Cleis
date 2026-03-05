//! Sharded storage engine for Cleis.
//!
//! This crate provides the [`Engine`] orchestrator, individual [`Shard`]
//! workers (each running on a dedicated tokio task), the key→shard
//! [`ShardMap`] routing layer, secondary index support via
//! [`IndexRegistry`], and memory management with configurable eviction.

pub mod engine;
pub mod fanout;
pub mod field_extract;
pub mod index;
pub mod index_registry;
pub mod memory;
pub mod message;
pub mod shard;
pub mod shard_map;
pub mod ttl;

pub use engine::{Engine, EvictFn, ExpireFn, TtlDeleteFn};
pub use index::{BTreeIndex, HashIndex, IndexType, SecondaryIndex};
pub use index_registry::IndexRegistry;
pub use memory::{EvictionPolicy, MemoryManager};
pub use message::{ShardHandle, ShardMessage};
pub use shard::{Shard, ShardStats};
pub use shard_map::{ShardMap, SharedShardMap};
