//! Transaction identifiers and state machine.
//!
//! [`TxnId`] is a globally unique transaction identifier that packs a node ID
//! and monotonic counter into a single `u64`. In single-node mode the node ID
//! is zero; in cluster mode each node gets a unique 16-bit ID so that
//! transaction IDs are globally unique without coordination.
//!
//! Layout: `[node_id: 16 bits][counter: 48 bits]`

use serde::{Deserialize, Serialize};

/// Number of bits reserved for the monotonic counter in the packed `TxnId`.
const COUNTER_BITS: u32 = 48;

/// Bitmask for extracting the 48-bit counter from the packed `u64`.
const COUNTER_MASK: u64 = (1u64 << COUNTER_BITS) - 1; // 0x0000_FFFF_FFFF_FFFF

/// Transaction identifier.
///
/// - **Single-node mode**: monotonic `u64` counter from `AtomicU64` (node ID = 0).
/// - **Cluster mode**: `(NodeId:16, counter:48)` packed into `u64` to guarantee
///   globally unique TxnIds without cross-node coordination.
///
/// The packed layout ensures that `Ord` comparison is well-defined, though
/// note that ordering across different node IDs is arbitrary (node ID is in
/// the high bits).
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Debug, Serialize, Deserialize)]
pub struct TxnId(u64);

impl TxnId {
    /// Create a `TxnId` from a raw `u64` value.
    ///
    /// Primarily used for single-node mode where the entire `u64` is a
    /// monotonic counter (node ID bits are zero).
    #[inline]
    pub fn new(raw: u64) -> Self {
        TxnId(raw)
    }

    /// Create a `TxnId` from a node ID and a per-node monotonic counter.
    ///
    /// The node ID occupies the upper 16 bits, and the counter occupies the
    /// lower 48 bits. If `counter` exceeds 48 bits, the upper bits are
    /// silently truncated.
    #[inline]
    pub fn from_parts(node_id: u16, counter: u64) -> Self {
        TxnId(((node_id as u64) << COUNTER_BITS) | (counter & COUNTER_MASK))
    }

    /// Extract the originating node ID (upper 16 bits).
    ///
    /// Returns `0` for single-node transactions.
    #[inline]
    pub fn node_id(self) -> u16 {
        (self.0 >> COUNTER_BITS) as u16
    }

    /// Extract the monotonic counter (lower 48 bits).
    #[inline]
    pub fn counter(self) -> u64 {
        self.0 & COUNTER_MASK
    }

    /// Raw packed `u64` representation for serialization.
    #[inline]
    pub fn as_u64(self) -> u64 {
        self.0
    }
}

impl std::fmt::Display for TxnId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        if self.node_id() == 0 {
            // Single-node format: omit the node ID for brevity
            write!(f, "txn:{}", self.counter())
        } else {
            // Cluster format: include node ID for disambiguation
            write!(f, "txn:{}:{}", self.node_id(), self.counter())
        }
    }
}

/// State machine for a single MVCC transaction.
///
/// Transitions: `Active -> Committed` or `Active -> Aborted`.
/// Once a transaction leaves the `Active` state it cannot return.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TxnState {
    /// Transaction is in progress and may read/write.
    Active,
    /// Transaction has been successfully committed; its writes are visible.
    Committed,
    /// Transaction has been rolled back; its writes are discarded.
    Aborted,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_txn_id_pack_unpack() {
        let txn = TxnId::from_parts(42, 123456789);
        assert_eq!(txn.node_id(), 42);
        assert_eq!(txn.counter(), 123456789);
    }

    #[test]
    fn test_txn_id_single_node() {
        let txn = TxnId::new(999);
        assert_eq!(txn.node_id(), 0);
        assert_eq!(txn.counter(), 999);
    }

    #[test]
    fn test_txn_id_ordering() {
        let a = TxnId::new(1);
        let b = TxnId::new(2);
        assert!(a < b);
    }

    #[test]
    fn test_txn_id_display_single_node() {
        let txn = TxnId::new(42);
        assert_eq!(format!("{txn}"), "txn:42");
    }

    #[test]
    fn test_txn_id_display_cluster() {
        let txn = TxnId::from_parts(3, 99);
        assert_eq!(format!("{txn}"), "txn:3:99");
    }

    #[test]
    fn test_txn_id_as_u64_round_trip() {
        let txn = TxnId::from_parts(7, 12345);
        let raw = txn.as_u64();
        let recovered = TxnId::new(raw);
        assert_eq!(recovered.node_id(), 7);
        assert_eq!(recovered.counter(), 12345);
    }

    #[test]
    fn test_txn_state_variants() {
        assert_eq!(TxnState::Active, TxnState::Active);
        assert_ne!(TxnState::Active, TxnState::Committed);
        assert_ne!(TxnState::Committed, TxnState::Aborted);
    }
}
