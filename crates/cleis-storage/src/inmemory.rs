//! In-memory storage backend for testing.
//!
//! Provides a [`InMemoryBackend`] that stores WAL entries in a `Vec` and
//! snapshots in a `HashMap`. No disk I/O is performed, making this backend
//! suitable for unit tests and integration tests.

use cleis_core::{ShardId, StorageError};
use parking_lot::Mutex;
use std::collections::HashMap;

use crate::backend::WalSeqNo;
use crate::wal::WalEntry;

/// In-memory storage backend for testing.
///
/// WAL is a Vec, snapshots are a HashMap. No disk I/O.
pub struct InMemoryBackend {
    wal: Mutex<Vec<WalEntry>>,
    snapshots: Mutex<HashMap<ShardId, Vec<u8>>>,
}

impl InMemoryBackend {
    /// Creates a new empty in-memory backend with no WAL entries or snapshots.
    pub fn new() -> Self {
        InMemoryBackend {
            wal: Mutex::new(Vec::new()),
            snapshots: Mutex::new(HashMap::new()),
        }
    }
}

impl Default for InMemoryBackend {
    fn default() -> Self {
        Self::new()
    }
}

impl crate::StorageBackend for InMemoryBackend {
    fn append_wal(&self, entry: &WalEntry) -> Result<(), StorageError> {
        self.wal.lock().push(entry.clone());
        Ok(())
    }

    fn flush_wal(&self) -> Result<(), StorageError> {
        // No-op for in-memory
        Ok(())
    }

    fn write_snapshot(&self, shard_id: ShardId, data: &[u8]) -> Result<(), StorageError> {
        self.snapshots.lock().insert(shard_id, data.to_vec());
        Ok(())
    }

    fn read_snapshot(&self, shard_id: ShardId) -> Result<Option<Vec<u8>>, StorageError> {
        Ok(self.snapshots.lock().get(&shard_id).cloned())
    }

    fn replay_wal(&self, from: WalSeqNo) -> Result<Vec<WalEntry>, StorageError> {
        let wal = self.wal.lock();
        Ok(wal.iter().filter(|e| e.seq_no >= from).cloned().collect())
    }

    fn latest_wal_seq(&self) -> Result<WalSeqNo, StorageError> {
        let wal = self.wal.lock();
        Ok(wal.last().map_or(0, |e| e.seq_no))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StorageBackend;
    use crate::wal::WalOp;
    use cleis_core::{HLCTimestamp, Key, TxnId, Value};

    fn make_entry(seq: u64) -> WalEntry {
        WalEntry {
            seq_no: seq,
            shard_id: ShardId(0),
            txn_id: TxnId::new(1),
            ts: HLCTimestamp::new(1000 + seq, 0),
            op: WalOp::Set {
                key: Key::new("ns", format!("key{seq}")),
                value: Value::Int(seq as i64),
                expires_at: None,
            },
        }
    }

    #[test]
    fn test_empty_backend() {
        let b = InMemoryBackend::new();
        assert_eq!(b.latest_wal_seq().unwrap(), 0);
        assert!(b.replay_wal(0).unwrap().is_empty());
        assert!(b.read_snapshot(ShardId(0)).unwrap().is_none());
    }

    #[test]
    fn test_append_and_replay() {
        let b = InMemoryBackend::new();
        b.append_wal(&make_entry(1)).unwrap();
        b.append_wal(&make_entry(2)).unwrap();
        b.append_wal(&make_entry(3)).unwrap();

        let all = b.replay_wal(0).unwrap();
        assert_eq!(all.len(), 3);

        let from2 = b.replay_wal(2).unwrap();
        assert_eq!(from2.len(), 2);
        assert_eq!(from2[0].seq_no, 2);
    }

    #[test]
    fn test_latest_wal_seq() {
        let b = InMemoryBackend::new();
        b.append_wal(&make_entry(10)).unwrap();
        b.append_wal(&make_entry(20)).unwrap();
        assert_eq!(b.latest_wal_seq().unwrap(), 20);
    }

    #[test]
    fn test_flush_is_noop() {
        let b = InMemoryBackend::new();
        assert!(b.flush_wal().is_ok());
    }

    #[test]
    fn test_snapshot_write_read() {
        let b = InMemoryBackend::new();
        let data = b"snapshot data for shard 5";
        b.write_snapshot(ShardId(5), data).unwrap();
        let read = b.read_snapshot(ShardId(5)).unwrap();
        assert_eq!(read.unwrap(), data.to_vec());
    }

    #[test]
    fn test_snapshot_overwrite() {
        let b = InMemoryBackend::new();
        b.write_snapshot(ShardId(0), b"v1").unwrap();
        b.write_snapshot(ShardId(0), b"v2").unwrap();
        let read = b.read_snapshot(ShardId(0)).unwrap();
        assert_eq!(read.unwrap(), b"v2".to_vec());
    }

    #[test]
    fn test_snapshot_missing_shard() {
        let b = InMemoryBackend::new();
        assert!(b.read_snapshot(ShardId(999)).unwrap().is_none());
    }

    #[test]
    fn test_default_impl() {
        let b = InMemoryBackend::default();
        assert_eq!(b.latest_wal_seq().unwrap(), 0);
    }
}
