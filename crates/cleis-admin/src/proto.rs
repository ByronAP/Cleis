//! Protobuf message types and tonic gRPC service stubs for Cleis
//! admin and cluster operations.
//!
//! This module is auto-generated from `.proto` definitions and provides two
//! submodules:
//!
//! - [`cluster_v1`] -- Internal cluster communication including Raft consensus,
//!   data replication streams, and shard migration transfers.
//! - [`admin_v1`] -- Administrative API for node/cluster introspection,
//!   slow-log retrieval, snapshot triggers, and index management.

/// Internal cluster gRPC service types.
///
/// Used exclusively for node-to-node communication within a Cleis cluster.
/// Covers Raft consensus RPCs (`AppendEntries`, `Vote`, `InstallSnapshot`),
/// bidirectional data replication streams, and bulk shard migration transfers.
pub mod cluster_v1 {
    tonic::include_proto!("cleis.cluster.v1");
}

/// Administrative gRPC service types.
///
/// Provides monitoring and management endpoints: node statistics, cluster
/// topology, shard-map inspection, slow-log queries, on-demand snapshot
/// triggers, and secondary index enumeration.
pub mod admin_v1 {
    tonic::include_proto!("cleis.admin.v1");
}
