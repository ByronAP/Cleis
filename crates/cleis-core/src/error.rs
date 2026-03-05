//! Error types for every Cleis subsystem.
//!
//! Each subsystem defines its own error enum (`TxnError`, `StorageError`, etc.)
//! and the top-level [`CleisError`] aggregates them all via `#[from]` conversions.

use crate::{HLCTimestamp, Key, ShardId, TxnId};
use std::time::Duration;

/// Top-level error type for Cleis, aggregating all subsystem errors.
///
/// Each variant wraps a subsystem-specific error and implements `From`
/// for ergonomic `?` propagation across crate boundaries.
#[derive(Debug, thiserror::Error)]
pub enum CleisError {
    /// Transaction subsystem error (conflicts, timeouts, deadlocks).
    #[error("transaction error: {0}")]
    Txn(#[from] TxnError),

    /// Storage subsystem error (WAL, snapshots, corruption).
    #[error("storage error: {0}")]
    Storage(#[from] StorageError),

    /// Wire protocol codec error (framing, serialization).
    #[error("codec error: {0}")]
    Codec(#[from] CodecError),

    /// CQL query engine error (parsing, planning, execution).
    #[error("query error: {0}")]
    Query(#[from] CqlError),

    /// Cluster / distributed system error (reachability, consensus).
    #[error("cluster error: {0}")]
    Cluster(#[from] ClusterError),

    /// Authentication / authorization error.
    #[error("auth error: {0}")]
    Auth(#[from] AuthError),
}

/// Transaction-specific errors.
///
/// These errors arise during MVCC transaction lifecycle: conflicts at commit
/// time, expired transactions, and deadlock detection.
#[derive(Debug, thiserror::Error)]
pub enum TxnError {
    /// Two transactions attempted to write the same key concurrently.
    #[error("write-write conflict on key {key} at ts {conflict_ts}")]
    WriteConflict {
        /// The key where the conflict was detected.
        key: Key,
        /// The timestamp of the conflicting write.
        conflict_ts: HLCTimestamp,
    },

    /// Transaction was not found -- it may have expired or been garbage-collected.
    #[error("transaction {0} not found (expired or already committed)")]
    NotFound(TxnId),

    /// Attempted to commit or modify a transaction that has already been committed.
    #[error("transaction {0} already committed")]
    AlreadyCommitted(TxnId),

    /// Transaction exceeded its maximum allowed duration.
    #[error("transaction {0} timed out after {1:?}")]
    Timeout(TxnId, Duration),

    /// Deadlock detected by the wait-for graph analysis.
    #[error("deadlock detected involving transaction {0}")]
    Deadlock(TxnId),
}

/// Storage subsystem errors.
///
/// Covers WAL writes/replays, snapshot I/O, and data corruption detection.
#[derive(Debug, thiserror::Error)]
pub enum StorageError {
    /// A WAL write could not be flushed to disk.
    #[error("WAL write failed: {0}")]
    WalWrite(#[source] std::io::Error),

    /// CRC checksum mismatch detected during WAL read, indicating corruption.
    #[error("WAL CRC mismatch at seq {seq_no}: expected {expected:#010x}, got {actual:#010x}")]
    WalCorruption {
        /// The WAL sequence number where corruption was detected.
        seq_no: u64,
        /// The expected CRC32 checksum.
        expected: u32,
        /// The actual CRC32 checksum read from disk.
        actual: u32,
    },

    /// Failed to write a shard snapshot to disk.
    #[error("snapshot write failed for shard {shard_id}: {source}")]
    SnapshotWrite {
        /// The shard whose snapshot failed.
        shard_id: ShardId,
        /// The underlying I/O error.
        #[source]
        source: std::io::Error,
    },

    /// No snapshot file exists for the requested shard.
    #[error("snapshot not found for shard {0}")]
    SnapshotNotFound(ShardId),

    /// An error occurred while replaying WAL entries during startup recovery.
    #[error("WAL replay error: {0}")]
    WalReplay(String),

    /// Snapshot file is corrupted (e.g., truncated, bad checksum).
    #[error("snapshot corrupted: {0}")]
    SnapshotCorrupted(String),
}

/// Codec / wire protocol errors.
///
/// Covers the CleisBin binary framing protocol: magic validation, version
/// negotiation, payload size limits, and MessagePack (de)serialization.
#[derive(Debug, thiserror::Error)]
pub enum CodecError {
    /// Frame magic bytes do not match the expected CleisBin signature.
    #[error("invalid magic bytes: expected 0xC1E1, got {0:#06x}")]
    BadMagic(u16),

    /// The protocol version in the frame header is not supported by this build.
    #[error("unsupported protocol version {0}")]
    UnsupportedVersion(u8),

    /// The payload length exceeds the configured maximum frame size.
    #[error("payload exceeds max size: {size} > {max}")]
    PayloadTooLarge {
        /// Actual payload size in bytes.
        size: u32,
        /// Configured maximum payload size in bytes.
        max: u32,
    },

    /// Failed to decode a MessagePack payload.
    #[error("MessagePack decode failed: {0}")]
    MsgpackDecode(String),

    /// The command code in the frame header is not recognized.
    #[error("unknown command code {0:#06x}")]
    UnknownCommand(u16),

    /// The response code in the frame header is not recognized.
    #[error("unknown response code {0:#06x}")]
    UnknownResponseCode(u16),

    /// LZ4 decompression of a compressed frame payload failed.
    #[error("lz4 decompression failed: {0}")]
    DecompressFailed(String),

    /// Failed to encode a value into MessagePack format.
    #[error("MessagePack encode failed: {0}")]
    MsgpackEncode(String),

    /// Not enough bytes available to parse a complete frame.
    #[error("incomplete frame: need {needed} bytes, have {have}")]
    Incomplete {
        /// Number of bytes required for a complete frame.
        needed: usize,
        /// Number of bytes currently available in the buffer.
        have: usize,
    },

    /// Underlying I/O error from the transport layer.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
}

/// CQL query engine errors.
///
/// Covers lexing/parsing failures, semantic analysis (unknown collections,
/// type mismatches), and index management errors.
#[derive(Debug, thiserror::Error)]
pub enum CqlError {
    /// The CQL parser encountered an unexpected token or structure.
    #[error("syntax error at position {pos}: {message}")]
    SyntaxError {
        /// Byte offset in the input where the error occurred.
        pos: usize,
        /// Human-readable description of the syntax error.
        message: String,
    },

    /// The `FROM` clause references a collection (namespace) that does not exist.
    #[error("unknown collection: {0}")]
    UnknownCollection(String),

    /// A `DROP INDEX` or query plan references an index that does not exist.
    #[error("unknown index: {0}")]
    UnknownIndex(String),

    /// A JSON field path (e.g., `$.user.name`) could not be resolved in the value.
    #[error("field path {path} not found in value")]
    FieldNotFound {
        /// The JSONPath-style field path that was not found.
        path: String,
    },

    /// An operation received a value of the wrong type.
    #[error("type mismatch: expected {expected}, got {actual}")]
    TypeError {
        /// The type that was expected.
        expected: String,
        /// The type that was actually encountered.
        actual: String,
    },

    /// Attempted to create an index that already exists on the given collection.
    #[error("index {name} already exists on collection {collection}")]
    IndexAlreadyExists {
        /// Name of the duplicate index.
        name: String,
        /// Collection the index belongs to.
        collection: String,
    },
}

/// Cluster / distributed system errors.
///
/// Covers node reachability, shard assignment, clock synchronization,
/// Raft consensus, and shard rebalancing.
#[derive(Debug, thiserror::Error)]
pub enum ClusterError {
    /// A node failed SWIM health checks and is considered unreachable.
    #[error("node {0} is not reachable")]
    NodeUnreachable(crate::NodeId),

    /// A shard has no primary node assigned (possibly after a node departure).
    #[error("shard {0} has no assigned primary")]
    ShardOrphaned(ShardId),

    /// The wall-clock difference between two nodes exceeds the HLC drift tolerance.
    #[error("clock drift too large: local={local_ms}ms, remote={remote_ms}ms")]
    ClockDrift {
        /// Local node's wall-clock time in milliseconds.
        local_ms: u64,
        /// Remote node's wall-clock time in milliseconds.
        remote_ms: u64,
    },

    /// An error from the Raft consensus subsystem.
    #[error("raft error: {0}")]
    Raft(String),

    /// A shard rebalance operation is currently in progress; the request should
    /// be retried after completion.
    #[error("rebalance in progress, retry after completion")]
    RebalanceInProgress,
}

/// Authentication / authorization errors.
///
/// Covers credential validation and ACL permission checks.
#[derive(Debug, thiserror::Error)]
pub enum AuthError {
    /// The supplied username/password or token is invalid.
    #[error("invalid credentials")]
    InvalidCredentials,

    /// The authenticated user lacks the required permission for this operation.
    #[error("permission denied: {action} on {resource}")]
    PermissionDenied {
        /// The action that was attempted (e.g., "DELETE", "WRITE").
        action: String,
        /// The resource the action targeted (e.g., "users:*").
        resource: String,
    },

    /// No authentication credentials were provided for a protected endpoint.
    #[error("authentication required")]
    NotAuthenticated,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_txn_error_display() {
        let key = Key::new("ns", "k");
        let ts = HLCTimestamp::new(100, 1);
        let err = TxnError::WriteConflict {
            key,
            conflict_ts: ts,
        };
        assert!(format!("{err}").contains("write-write conflict"));

        let err = TxnError::NotFound(TxnId::new(42));
        assert!(format!("{err}").contains("42"));

        let err = TxnError::AlreadyCommitted(TxnId::new(7));
        assert!(format!("{err}").contains("already committed"));

        let err = TxnError::Timeout(TxnId::new(1), std::time::Duration::from_secs(30));
        assert!(format!("{err}").contains("timed out"));

        let err = TxnError::Deadlock(TxnId::new(5));
        assert!(format!("{err}").contains("deadlock"));
    }

    #[test]
    fn test_storage_error_display() {
        let err = StorageError::WalCorruption {
            seq_no: 10,
            expected: 0xDEADBEEF,
            actual: 0xCAFEBABE,
        };
        let msg = format!("{err}");
        assert!(msg.contains("CRC mismatch"));

        let err = StorageError::SnapshotNotFound(ShardId(5));
        assert!(format!("{err}").contains("shard:5"));

        let err = StorageError::WalReplay("bad entry".into());
        assert!(format!("{err}").contains("bad entry"));

        let err = StorageError::SnapshotCorrupted("truncated".into());
        assert!(format!("{err}").contains("truncated"));
    }

    #[test]
    fn test_codec_error_display() {
        let err = CodecError::BadMagic(0xFFFF);
        assert!(format!("{err}").contains("magic"));

        let err = CodecError::UnsupportedVersion(99);
        assert!(format!("{err}").contains("99"));

        let err = CodecError::PayloadTooLarge { size: 100, max: 50 };
        assert!(format!("{err}").contains("100"));

        let err = CodecError::UnknownCommand(0xBEEF);
        assert!(format!("{err}").contains("0xbeef"));

        let err = CodecError::Incomplete {
            needed: 20,
            have: 5,
        };
        assert!(format!("{err}").contains("20"));
    }

    #[test]
    fn test_cql_error_display() {
        let err = CqlError::SyntaxError {
            pos: 10,
            message: "unexpected token".into(),
        };
        assert!(format!("{err}").contains("position 10"));

        let err = CqlError::UnknownCollection("foo".into());
        assert!(format!("{err}").contains("foo"));

        let err = CqlError::TypeError {
            expected: "int".into(),
            actual: "string".into(),
        };
        assert!(format!("{err}").contains("int"));
    }

    #[test]
    fn test_cluster_error_display() {
        let err = ClusterError::NodeUnreachable(crate::NodeId(42));
        assert!(format!("{err}").contains("42"));

        let err = ClusterError::ShardOrphaned(ShardId(100));
        assert!(format!("{err}").contains("100"));

        let err = ClusterError::ClockDrift {
            local_ms: 1000,
            remote_ms: 9000,
        };
        assert!(format!("{err}").contains("clock drift"));

        let err = ClusterError::RebalanceInProgress;
        assert!(format!("{err}").contains("rebalance"));
    }

    #[test]
    fn test_auth_error_display() {
        let err = AuthError::InvalidCredentials;
        assert!(format!("{err}").contains("invalid credentials"));

        let err = AuthError::PermissionDenied {
            action: "DELETE".into(),
            resource: "users:*".into(),
        };
        assert!(format!("{err}").contains("DELETE"));

        let err = AuthError::NotAuthenticated;
        assert!(format!("{err}").contains("authentication required"));
    }

    #[test]
    fn test_from_conversions() {
        let txn_err = TxnError::NotFound(TxnId::new(1));
        let cleis_err: CleisError = txn_err.into();
        assert!(matches!(cleis_err, CleisError::Txn(_)));

        let storage_err = StorageError::WalReplay("test".into());
        let cleis_err: CleisError = storage_err.into();
        assert!(matches!(cleis_err, CleisError::Storage(_)));

        let codec_err = CodecError::BadMagic(0);
        let cleis_err: CleisError = codec_err.into();
        assert!(matches!(cleis_err, CleisError::Codec(_)));

        let cql_err = CqlError::UnknownCollection("x".into());
        let cleis_err: CleisError = cql_err.into();
        assert!(matches!(cleis_err, CleisError::Query(_)));

        let cluster_err = ClusterError::RebalanceInProgress;
        let cleis_err: CleisError = cluster_err.into();
        assert!(matches!(cleis_err, CleisError::Cluster(_)));

        let auth_err = AuthError::NotAuthenticated;
        let cleis_err: CleisError = auth_err.into();
        assert!(matches!(cleis_err, CleisError::Auth(_)));
    }
}
