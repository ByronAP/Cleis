//! Snapshot serialization and recovery types.
//!
//! A snapshot captures the latest version of every key in a single shard,
//! along with index metadata needed to rebuild secondary indexes on recovery.
//! Snapshots are serialized with bincode and written atomically (temp file + rename).
//!
//! During recovery, the engine loads the latest snapshot per shard, then replays
//! WAL entries from the snapshot's sequence number forward to reconstruct any
//! writes that occurred after the snapshot was taken.

use cleis_core::{HLCTimestamp, Key, ShardId, Value};
use serde::{Deserialize, Serialize};

/// Snapshot data for a single shard.
///
/// Only the latest version of each key is stored (no history).
/// History is reconstructed from WAL if needed for time-travel during recovery.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SnapshotData {
    /// Which shard this snapshot belongs to.
    pub shard_id: ShardId,
    /// WAL sequence number at time of snapshot.
    /// Recovery replays from this point forward.
    pub wal_seq_no: u64,
    /// HLC timestamp when the snapshot was taken.
    pub timestamp: HLCTimestamp,
    /// Latest version of each key.
    pub entries: Vec<SnapshotEntry>,
    /// Index definitions (data is rebuilt from entries on load).
    pub indexes: Vec<IndexMetadata>,
}

/// A single key-value entry in a snapshot.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SnapshotEntry {
    pub key: Key,
    pub value: Value,
    pub commit_ts: HLCTimestamp,
    pub expires_at: Option<HLCTimestamp>,
}

/// Metadata about an index (stored in snapshots for rebuild after recovery).
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct IndexMetadata {
    pub name: String,
    pub namespace: String,
    pub field_path: String,
    pub index_type: String, // "hash", "btree", "fulltext"
}

impl SnapshotData {
    /// Serialize snapshot to bytes using bincode.
    pub fn to_bytes(&self) -> Result<Vec<u8>, cleis_core::StorageError> {
        bincode::serde::encode_to_vec(self, bincode::config::standard())
            .map_err(|e| cleis_core::StorageError::SnapshotCorrupted(format!("serialize: {}", e)))
    }

    /// Deserialize snapshot from bytes.
    pub fn from_bytes(data: &[u8]) -> Result<Self, cleis_core::StorageError> {
        let (snap, _): (Self, _) =
            bincode::serde::decode_from_slice(data, bincode::config::standard()).map_err(|e| {
                cleis_core::StorageError::SnapshotCorrupted(format!("deserialize: {}", e))
            })?;
        Ok(snap)
    }

    /// Create a new empty snapshot for a shard.
    pub fn empty(shard_id: ShardId) -> Self {
        SnapshotData {
            shard_id,
            wal_seq_no: 0,
            timestamp: HLCTimestamp::ZERO,
            entries: Vec::new(),
            indexes: Vec::new(),
        }
    }
}

/// Recovery result from loading a snapshot and replaying WAL.
pub struct RecoveryState {
    /// Entries recovered per shard: (key, value, commit_ts, expires_at).
    pub shard_entries: Vec<(ShardId, Vec<SnapshotEntry>)>,
    /// The highest WAL sequence number replayed.
    pub last_wal_seq: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn test_snapshot_roundtrip() {
        let snap = SnapshotData {
            shard_id: ShardId(42),
            wal_seq_no: 12345,
            timestamp: HLCTimestamp::from_u64(99999),
            entries: vec![
                SnapshotEntry {
                    key: Key::parse("test:key1"),
                    value: Value::Int(42),
                    commit_ts: HLCTimestamp::from_u64(100),
                    expires_at: None,
                },
                SnapshotEntry {
                    key: Key::parse("test:key2"),
                    value: Value::Bytes(Bytes::from("hello")),
                    commit_ts: HLCTimestamp::from_u64(200),
                    expires_at: Some(HLCTimestamp::from_u64(300)),
                },
            ],
            indexes: vec![IndexMetadata {
                name: "idx_age".to_string(),
                namespace: "users".to_string(),
                field_path: "$.age".to_string(),
                index_type: "btree".to_string(),
            }],
        };

        let bytes = snap.to_bytes().unwrap();
        let restored = SnapshotData::from_bytes(&bytes).unwrap();

        assert_eq!(restored.shard_id, ShardId(42));
        assert_eq!(restored.wal_seq_no, 12345);
        assert_eq!(restored.entries.len(), 2);
        assert_eq!(restored.indexes.len(), 1);
    }
}
