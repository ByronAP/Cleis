//! Multi-version concurrency control (MVCC) for the Cleis data engine.
//!
//! This crate implements snapshot-isolated transactions with write-write
//! conflict detection, providing serializable-snapshot isolation (SSI) guarantees.
//!
//! # Architecture
//!
//! - [`VersionChain`] — per-key immutable linked list of versions, with an
//!   [`ArcSwap`](arc_swap::ArcSwap) head for zero-lock reads.
//! - [`Transaction`] — represents an active MVCC transaction with a snapshot
//!   timestamp, buffered write intents, and a read set for conflict tracking.
//! - [`TransactionManager`] — central coordinator (one per node) that handles
//!   `begin`, `commit`, `abort`, and timeout reaping. Write locks are acquired
//!   in sorted key order at commit time to prevent deadlocks.
//! - [`gc::PruneFn`] — type alias for the version chain pruning callback,
//!   used by the engine's GC router to reclaim old versions.
//!
//! # Concurrency Model
//!
//! Reads are always lock-free: `VersionChain::visible_at()` loads the head
//! pointer atomically and walks the chain without any mutex. Writers only
//! acquire per-key write locks at commit time via a `DashMap<u64, TxnId>`
//! keyed by the hash of the key's routing bytes.

pub mod gc;
pub mod transaction;
pub mod txn_manager;
pub mod version;

pub use gc::PruneFn;
pub use transaction::{Transaction, WriteIntent};
pub use txn_manager::TransactionManager;
pub use version::{Version, VersionChain};
