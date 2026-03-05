//! Storage backend trait definition.
//!
//! This module defines the [`StorageBackend`] trait that all persistence
//! implementations must satisfy, along with the [`WalSeqNo`] type alias
//! used for monotonic WAL ordering.

use cleis_core::{ShardId, StorageError};

/// Monotonically increasing WAL sequence number assigned to each committed write.
pub type WalSeqNo = u64;

/// Trait for pluggable storage backends.
///
/// Three implementations:
/// - `InMemoryBackend` — for testing (Vec-backed WAL, HashMap snapshots).
/// - `WalBackend` — default production backend (file-based WAL + snapshots).
/// - `RocksDbBackend` — optional, behind `--features rocksdb` (Phase 5).
pub trait StorageBackend: Send + Sync + 'static {
    /// Append a single entry to the WAL. May buffer internally.
    fn append_wal(&self, entry: &super::WalEntry) -> Result<(), StorageError>;

    /// Fsync the WAL to disk. Called based on fsync_policy config.
    fn flush_wal(&self) -> Result<(), StorageError>;

    /// Write a snapshot for a single shard. Atomic (temp file + rename).
    fn write_snapshot(&self, shard_id: ShardId, data: &[u8]) -> Result<(), StorageError>;

    /// Read the latest snapshot for a shard. Returns None if no snapshot exists.
    fn read_snapshot(&self, shard_id: ShardId) -> Result<Option<Vec<u8>>, StorageError>;

    /// Replay WAL entries starting from a sequence number.
    fn replay_wal(&self, from: WalSeqNo) -> Result<Vec<super::WalEntry>, StorageError>;

    /// Return the highest WAL sequence number persisted.
    fn latest_wal_seq(&self) -> Result<WalSeqNo, StorageError>;
}
