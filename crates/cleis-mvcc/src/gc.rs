//! Garbage collection types for MVCC version chains.
//!
//! GC is driven by the engine's `gc_router` task which receives dirty-key
//! notifications from the commit path, batches them, and sends `GcPrune`
//! messages to the appropriate shard. This module provides shared type aliases
//! used by the GC infrastructure.

use cleis_core::{HLCTimestamp, Key};

/// Type alias for the version chain pruning callback.
///
/// Takes (key, horizon) and returns the number of versions pruned.
/// Versions with `commit_ts` below the horizon are no longer visible
/// to any active transaction and can be safely reclaimed.
pub type PruneFn = Box<dyn Fn(&Key, HLCTimestamp) -> usize + Send + Sync>;
