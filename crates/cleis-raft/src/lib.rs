//! Raft-based cluster coordination for Cleis.
//!
//! This crate implements the [`ClusterStateMachine`] that replicates shard
//! assignments, node membership, and configuration changes via Raft consensus.
//!
//! # Architecture
//!
//! Raft is used for **metadata only** — data writes never go through Raft.
//! Only shard map updates, node membership changes, and cluster-wide
//! configuration are replicated through the Raft log. This keeps the
//! consensus path lightweight while ensuring all nodes converge on the
//! same cluster topology.
//!
//! # Log Entry Types
//!
//! See [`ClusterLogEntry`] for the four entry variants:
//! - [`ClusterLogEntry::NodeJoin`] — a new node joins the cluster
//! - [`ClusterLogEntry::NodeLeave`] — a node departs (graceful or eviction)
//! - [`ClusterLogEntry::ShardMapUpdate`] — new shard-to-node assignments
//! - [`ClusterLogEntry::ConfigUpdate`] — cluster-wide configuration change

pub mod raft_node;
pub mod state_machine;
pub mod types;

pub use raft_node::{LogEntry, RaftNode, RaftRole, SnapshotPayload};
pub use state_machine::{ClusterLogEntry, ClusterStateMachine, ShardAssignment};
pub use types::{ClusterConfig, NodeInfo, NodeState};
