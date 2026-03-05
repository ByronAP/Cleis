//! Write-Ahead Log (WAL) backend for durable persistence.
//!
//! WAL files use a framed binary format with CRC32 integrity checks:
//!
//! ```text
//! [entry_len:4 LE][payload:N (bincode-encoded WalEntry)][crc32:4 LE]
//! ```
//!
//! Files are named `wal-{node_id}-{start_seq_no}.wal` and are rotated when
//! the current file exceeds [`DEFAULT_MAX_WAL_FILE_SIZE`]. The CRC covers both
//! the length prefix and the payload bytes, allowing detection of partial writes
//! and bit-rot during replay.

use cleis_core::{HLCTimestamp, Key, ShardId, TxnId, Value};
use serde::{Deserialize, Serialize};

/// A single WAL record. Corresponds to one committed write.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct WalEntry {
    /// Monotonic per-node sequence number.
    pub seq_no: u64,
    /// Which shard this write belongs to.
    pub shard_id: ShardId,
    /// Commit timestamp of the transaction.
    pub ts: HLCTimestamp,
    /// Transaction that produced this write.
    pub txn_id: TxnId,
    /// The operation performed.
    pub op: WalOp,
}

/// The operation recorded in a WAL entry.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub enum WalOp {
    /// Key was set to a value.
    Set {
        key: Key,
        value: Value,
        expires_at: Option<HLCTimestamp>,
    },
    /// Key was deleted (tombstone).
    Delete { key: Key },
    /// Multi-key transaction commit marker.
    /// Lists all keys in the transaction. Used during recovery to determine
    /// if a transaction was fully committed.
    TxnCommit { keys: Vec<Key> },
}

/// Size in bytes of the entry length prefix in each WAL record.
const ENTRY_LEN_SIZE: usize = 4;

/// Size in bytes of the CRC32 checksum appended to each WAL record.
const CRC_SIZE: usize = 4;

/// Minimum number of bytes needed to read the length + CRC of a WAL record.
const MIN_RECORD_HEADER: usize = ENTRY_LEN_SIZE + CRC_SIZE;

/// Default maximum WAL file size before rotation (256 MiB).
pub const DEFAULT_MAX_WAL_FILE_SIZE: u64 = 256 * 1024 * 1024;

/// File-based WAL backend.
///
/// WAL files are named `wal-{node_id}-{start_seq_no}.wal` and rotated when the
/// current file exceeds `max_file_size`. Each record is framed with a 4-byte
/// length prefix, the bincode-encoded payload, and a 4-byte CRC32 checksum.
pub struct WalBackend {
    /// Root directory for WAL files and snapshot subdirectory.
    data_dir: std::path::PathBuf,
    /// Node identifier embedded in WAL filenames for multi-node deployments.
    node_id: u64,
    /// Next sequence number to assign. Atomically incremented per write.
    current_seq: std::sync::atomic::AtomicU64,
    /// Maximum WAL file size in bytes before rotating to a new file.
    max_file_size: u64,
    /// Active WAL file writer, lazily initialized on first append.
    writer: parking_lot::Mutex<Option<WalWriter>>,
}

/// Active WAL file handle with write position tracking.
struct WalWriter {
    /// Open file handle in append mode.
    file: std::fs::File,
    /// Path to the current WAL file (retained for diagnostics).
    _path: std::path::PathBuf,
    /// Starting sequence number for this WAL file (used in filename).
    _start_seq: u64,
    /// Total bytes written to this file, used to decide when to rotate.
    bytes_written: u64,
}

impl WalBackend {
    /// Create a new WAL backend at the given data directory.
    pub fn new(
        data_dir: impl Into<std::path::PathBuf>,
        node_id: u64,
        max_file_size: u64,
    ) -> Result<Self, cleis_core::StorageError> {
        let dir = data_dir.into();
        std::fs::create_dir_all(&dir).map_err(cleis_core::StorageError::WalWrite)?;

        // Find the latest sequence number from existing WAL files
        let latest_seq = Self::scan_latest_seq(&dir);

        Ok(WalBackend {
            data_dir: dir,
            node_id,
            current_seq: std::sync::atomic::AtomicU64::new(latest_seq + 1),
            max_file_size,
            writer: parking_lot::Mutex::new(None),
        })
    }

    /// Scan all WAL files in `dir` to find the highest persisted sequence number.
    ///
    /// Tolerates corrupted trailing records (partial writes from a crash) by
    /// stopping at the first CRC mismatch within each file.
    fn scan_latest_seq(dir: &std::path::Path) -> u64 {
        let mut max_seq = 0u64;
        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.flatten() {
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if name.starts_with("wal-")
                    && name.ends_with(".wal")
                    && let Ok(data) = std::fs::read(entry.path())
                {
                    Self::parse_wal_records(&data, |wal_entry| {
                        max_seq = max_seq.max(wal_entry.seq_no);
                        Ok(())
                    })
                    .ok(); // Tolerate corruption at end of file during scan
                }
            }
        }
        max_seq
    }

    /// Parse WAL records from a raw byte buffer, calling `visitor` for each valid entry.
    ///
    /// Record format: `[entry_len:4 LE][payload:N][crc32:4 LE]`
    ///
    /// Returns `Ok(())` if all records were parsed successfully. Returns an error
    /// on CRC mismatch or deserialization failure. Stops at the first error.
    pub fn parse_wal_records(
        data: &[u8],
        mut visitor: impl FnMut(WalEntry) -> Result<(), cleis_core::StorageError>,
    ) -> Result<(), cleis_core::StorageError> {
        let mut offset = 0;
        while offset + MIN_RECORD_HEADER <= data.len() {
            let entry_len =
                u32::from_le_bytes(data[offset..offset + ENTRY_LEN_SIZE].try_into().unwrap())
                    as usize;

            let record_size = ENTRY_LEN_SIZE + entry_len + CRC_SIZE;
            if offset + record_size > data.len() {
                break; // Partial write at end of file
            }

            let payload = &data[offset + ENTRY_LEN_SIZE..offset + ENTRY_LEN_SIZE + entry_len];
            let stored_crc = u32::from_le_bytes(
                data[offset + ENTRY_LEN_SIZE + entry_len
                    ..offset + ENTRY_LEN_SIZE + entry_len + CRC_SIZE]
                    .try_into()
                    .unwrap(),
            );

            // CRC covers length prefix + payload
            let computed_crc = {
                let mut hasher = crc32fast::Hasher::new();
                hasher.update(&data[offset..offset + ENTRY_LEN_SIZE]);
                hasher.update(payload);
                hasher.finalize()
            };

            if stored_crc != computed_crc {
                return Err(cleis_core::StorageError::WalCorruption {
                    seq_no: 0, // Unknown — record is corrupt
                    expected: computed_crc,
                    actual: stored_crc,
                });
            }

            match bincode::serde::decode_from_slice::<WalEntry, _>(
                payload,
                bincode::config::standard(),
            ) {
                Ok((entry, _)) => visitor(entry)?,
                Err(e) => {
                    return Err(cleis_core::StorageError::WalReplay(e.to_string()));
                }
            }

            offset += record_size;
        }
        Ok(())
    }

    fn ensure_writer(
        &self,
        writer_guard: &mut Option<WalWriter>,
        seq_no: u64,
    ) -> Result<(), cleis_core::StorageError> {
        let needs_new = match writer_guard {
            Some(w) => w.bytes_written >= self.max_file_size,
            None => true,
        };

        if needs_new {
            // Sync old file before rotating to ensure durability
            if let Some(old_writer) = writer_guard.as_ref() {
                old_writer
                    .file
                    .sync_all()
                    .map_err(cleis_core::StorageError::WalWrite)?;
            }

            let path = self
                .data_dir
                .join(format!("wal-{}-{}.wal", self.node_id, seq_no));
            let file = std::fs::OpenOptions::new()
                .create(true)
                .append(true)
                .open(&path)
                .map_err(cleis_core::StorageError::WalWrite)?;
            *writer_guard = Some(WalWriter {
                file,
                _path: path,
                _start_seq: seq_no,
                bytes_written: 0,
            });
        }
        Ok(())
    }
}

impl super::StorageBackend for WalBackend {
    fn append_wal(&self, entry: &WalEntry) -> Result<(), cleis_core::StorageError> {
        use std::io::Write;

        let payload = bincode::serde::encode_to_vec(entry, bincode::config::standard())
            .map_err(|e| cleis_core::StorageError::WalWrite(std::io::Error::other(e)))?;

        let entry_len = payload.len() as u32;
        let entry_len_bytes = entry_len.to_le_bytes();

        // CRC covers entry_len bytes + payload
        let crc = {
            let mut hasher = crc32fast::Hasher::new();
            hasher.update(&entry_len_bytes);
            hasher.update(&payload);
            hasher.finalize()
        };

        let mut guard = self.writer.lock();
        self.ensure_writer(&mut guard, entry.seq_no)?;
        let writer = guard.as_mut().unwrap();

        writer
            .file
            .write_all(&entry_len_bytes)
            .map_err(cleis_core::StorageError::WalWrite)?;
        writer
            .file
            .write_all(&payload)
            .map_err(cleis_core::StorageError::WalWrite)?;
        writer
            .file
            .write_all(&crc.to_le_bytes())
            .map_err(cleis_core::StorageError::WalWrite)?;
        writer.bytes_written += ENTRY_LEN_SIZE as u64 + payload.len() as u64 + CRC_SIZE as u64;

        Ok(())
    }

    fn flush_wal(&self) -> Result<(), cleis_core::StorageError> {
        use std::io::Write;
        let guard = self.writer.lock();
        if let Some(writer) = guard.as_ref() {
            let mut f = &writer.file;
            f.flush().map_err(cleis_core::StorageError::WalWrite)?;
            writer
                .file
                .sync_all()
                .map_err(cleis_core::StorageError::WalWrite)?;
        }
        Ok(())
    }

    fn write_snapshot(
        &self,
        shard_id: ShardId,
        data: &[u8],
    ) -> Result<(), cleis_core::StorageError> {
        let seq = self.current_seq.load(std::sync::atomic::Ordering::Relaxed);
        let snap_dir = self.data_dir.join("snapshots");
        std::fs::create_dir_all(&snap_dir).map_err(|e| {
            cleis_core::StorageError::SnapshotWrite {
                shard_id,
                source: e,
            }
        })?;

        let tmp_path = snap_dir.join(format!("snapshot-{}-{}.snap.tmp", shard_id.0, seq));
        let final_path = snap_dir.join(format!("snapshot-{}-{}.snap", shard_id.0, seq));

        std::fs::write(&tmp_path, data).map_err(|e| cleis_core::StorageError::SnapshotWrite {
            shard_id,
            source: e,
        })?;
        std::fs::rename(&tmp_path, &final_path).map_err(|e| {
            cleis_core::StorageError::SnapshotWrite {
                shard_id,
                source: e,
            }
        })?;
        Ok(())
    }

    fn read_snapshot(
        &self,
        shard_id: ShardId,
    ) -> Result<Option<Vec<u8>>, cleis_core::StorageError> {
        let snap_dir = self.data_dir.join("snapshots");
        if !snap_dir.exists() {
            return Ok(None);
        }

        // Find the latest snapshot for this shard
        let mut latest: Option<(u64, std::path::PathBuf)> = None;
        if let Ok(entries) = std::fs::read_dir(&snap_dir) {
            let prefix = format!("snapshot-{}-", shard_id.0);
            for entry in entries.flatten() {
                let name = entry.file_name();
                let name_str = name.to_string_lossy();
                if name_str.starts_with(&prefix) && name_str.ends_with(".snap") {
                    // Extract seq number
                    let rest = &name_str[prefix.len()..name_str.len() - 5];
                    if let Ok(seq) = rest.parse::<u64>()
                        && latest.as_ref().is_none_or(|(s, _)| seq > *s)
                    {
                        latest = Some((seq, entry.path()));
                    }
                }
            }
        }

        match latest {
            Some((_, path)) => {
                let data = std::fs::read(path).map_err(|e| {
                    cleis_core::StorageError::SnapshotCorrupted(format!(
                        "failed to read snapshot for shard {}: {}",
                        shard_id.0, e
                    ))
                })?;
                Ok(Some(data))
            }
            None => Ok(None),
        }
    }

    fn replay_wal(&self, from: super::WalSeqNo) -> Result<Vec<WalEntry>, cleis_core::StorageError> {
        let mut entries = Vec::new();

        // Read all WAL files in filename order, collect entries with seq_no >= from
        if let Ok(dir_entries) = std::fs::read_dir(&self.data_dir) {
            let mut wal_files: Vec<_> = dir_entries
                .flatten()
                .filter(|e| {
                    let n = e.file_name();
                    let n = n.to_string_lossy();
                    n.starts_with("wal-") && n.ends_with(".wal")
                })
                .collect();
            // Sort by numeric sequence number, not lexicographically.
            // Filenames are "wal-{node_id}-{seq}.wal" — lexicographic sort breaks
            // when seq crosses digit boundaries (e.g., "10" < "9" as strings).
            wal_files.sort_by_key(|e| {
                let name = e.file_name();
                let name = name.to_string_lossy();
                name.strip_prefix("wal-")
                    .and_then(|s| s.strip_suffix(".wal"))
                    .and_then(|s| s.rsplit('-').next())
                    .and_then(|s| s.parse::<u64>().ok())
                    .unwrap_or(0)
            });

            for file_entry in wal_files {
                let data =
                    std::fs::read(file_entry.path()).map_err(cleis_core::StorageError::WalWrite)?;
                Self::parse_wal_records(&data, |entry| {
                    if entry.seq_no >= from {
                        entries.push(entry);
                    }
                    Ok(())
                })?;
            }
        }

        entries.sort_by_key(|e| e.seq_no);
        Ok(entries)
    }

    fn latest_wal_seq(&self) -> Result<super::WalSeqNo, cleis_core::StorageError> {
        Ok(self
            .current_seq
            .load(std::sync::atomic::Ordering::Relaxed)
            .saturating_sub(1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::StorageBackend;
    use tempfile::TempDir;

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
    fn test_wal_backend_new() {
        let tmp = TempDir::new().unwrap();
        let backend = WalBackend::new(tmp.path(), 1, 256 * 1024 * 1024);
        assert!(backend.is_ok());
    }

    #[test]
    fn test_wal_backend_append_and_replay() {
        let tmp = TempDir::new().unwrap();
        let backend = WalBackend::new(tmp.path(), 1, 256 * 1024 * 1024).unwrap();

        backend.append_wal(&make_entry(1)).unwrap();
        backend.append_wal(&make_entry(2)).unwrap();
        backend.append_wal(&make_entry(3)).unwrap();

        let all = backend.replay_wal(0).unwrap();
        assert_eq!(all.len(), 3);
        assert_eq!(all[0].seq_no, 1);
        assert_eq!(all[2].seq_no, 3);
    }

    #[test]
    fn test_wal_backend_replay_from_offset() {
        let tmp = TempDir::new().unwrap();
        let backend = WalBackend::new(tmp.path(), 1, 256 * 1024 * 1024).unwrap();

        for i in 1..=5 {
            backend.append_wal(&make_entry(i)).unwrap();
        }

        let from3 = backend.replay_wal(3).unwrap();
        assert_eq!(from3.len(), 3);
        assert_eq!(from3[0].seq_no, 3);
    }

    #[test]
    fn test_wal_backend_flush() {
        let tmp = TempDir::new().unwrap();
        let backend = WalBackend::new(tmp.path(), 1, 256 * 1024 * 1024).unwrap();
        backend.append_wal(&make_entry(1)).unwrap();
        assert!(backend.flush_wal().is_ok());
    }

    #[test]
    fn test_wal_backend_snapshot_round_trip() {
        let tmp = TempDir::new().unwrap();
        let backend = WalBackend::new(tmp.path(), 1, 256 * 1024 * 1024).unwrap();

        let data = b"shard 7 snapshot data here";
        backend.write_snapshot(ShardId(7), data).unwrap();

        let read = backend.read_snapshot(ShardId(7)).unwrap();
        assert_eq!(read.unwrap(), data.to_vec());
    }

    #[test]
    fn test_wal_backend_snapshot_missing() {
        let tmp = TempDir::new().unwrap();
        let backend = WalBackend::new(tmp.path(), 1, 256 * 1024 * 1024).unwrap();
        assert!(backend.read_snapshot(ShardId(99)).unwrap().is_none());
    }

    #[test]
    fn test_wal_backend_persistence_across_instances() {
        let tmp = TempDir::new().unwrap();
        {
            let backend = WalBackend::new(tmp.path(), 1, 256 * 1024 * 1024).unwrap();
            backend.append_wal(&make_entry(10)).unwrap();
            backend.append_wal(&make_entry(20)).unwrap();
        }
        // Re-open
        let backend2 = WalBackend::new(tmp.path(), 1, 256 * 1024 * 1024).unwrap();
        let entries = backend2.replay_wal(0).unwrap();
        assert_eq!(entries.len(), 2);
    }
}
