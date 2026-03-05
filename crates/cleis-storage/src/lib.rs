//! Pluggable storage backends for the Cleis data engine.
//!
//! This crate defines the [`StorageBackend`] trait and provides implementations:
//!
//! - [`InMemoryBackend`] — Vec-backed WAL and HashMap snapshots for testing (no disk I/O).
//! - [`WalBackend`] — File-based WAL with atomic snapshots for production use.
//! - [`DiskTier`] — Sled-backed cold storage for evicted keys (behind `disk-tier` feature).
//!
//! # Recovery Model
//!
//! On startup, Cleis loads the latest per-shard snapshot and replays WAL entries
//! from the snapshot's sequence number forward. Time-travel history beyond the
//! snapshot is reconstructed from WAL records. See [`snapshot::RecoveryState`] for
//! the recovery result type.
//!
//! # On-Disk Format
//!
//! WAL records use a self-describing framed format with CRC32 integrity checks.
//! See [`wal`] module documentation for the byte-level layout.
//!
//! Snapshots use bincode serialization with atomic write (temp file + rename).

pub mod backend;
pub mod inmemory;
pub mod snapshot;
pub mod wal;

#[cfg(feature = "disk-tier")]
pub mod disk_tier;

pub use backend::{StorageBackend, WalSeqNo};
pub use inmemory::InMemoryBackend;
pub use snapshot::{IndexMetadata, RecoveryState, SnapshotData, SnapshotEntry};
pub use wal::{WalBackend, WalEntry, WalOp};

#[cfg(feature = "disk-tier")]
pub use disk_tier::DiskTier;
