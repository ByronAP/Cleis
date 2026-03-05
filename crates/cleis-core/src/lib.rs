//! Core types and abstractions shared across all Cleis crates.
//!
//! This crate defines the fundamental building blocks: [`Key`], [`Value`],
//! [`HLCTimestamp`], [`TxnId`], [`TtlPolicy`], and error types. It has
//! zero dependencies on other Cleis crates and sits at the bottom of the
//! dependency graph.

pub mod error;
pub mod key;
pub mod timestamp;
pub mod ttl;
pub mod txn;
pub mod types;
pub mod value;

pub use error::*;
pub use key::Key;
pub use timestamp::HLCTimestamp;
pub use ttl::TtlPolicy;
pub use txn::{TxnId, TxnState};
pub use types::{NodeId, ShardId};
pub use value::{StreamEntry, Value};
