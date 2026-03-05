//! Transaction types and write intent buffering.
//!
//! A [`Transaction`] represents a single MVCC snapshot-isolation transaction.
//! Reads see a consistent snapshot at `read_ts`, and writes are buffered as
//! [`WriteIntent`]s until commit time, when they are validated and applied to
//! the version chains.

use cleis_core::{HLCTimestamp, Key, TtlPolicy, TxnId, TxnState, Value};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

/// A buffered write that hasn't been applied to a version chain yet.
/// Lives in a Transaction's `write_buffer` until COMMIT.
#[derive(Clone)]
pub struct WriteIntent {
    /// `None` = delete (will create a tombstone Version).
    pub value: Option<Arc<Value>>,
    /// TTL to apply. Resolved to absolute HLCTimestamp at commit time.
    pub ttl: Option<TtlPolicy>,
}

/// A single MVCC transaction.
pub struct Transaction {
    /// Unique transaction identifier.
    pub id: TxnId,
    /// Current state of this transaction.
    pub state: TxnState,
    /// Snapshot timestamp — all reads see the DB as of this moment.
    pub read_ts: HLCTimestamp,
    /// Assigned at commit time. All new versions use this as `commit_ts`.
    pub commit_ts: Option<HLCTimestamp>,
    /// Buffered writes, keyed by full Key. Applied to version chains at commit.
    pub write_buffer: BTreeMap<Key, WriteIntent>,
    /// Keys read during this transaction.
    /// Stored as (Key, version_commit_ts_seen). Used for SSI tracking.
    pub read_set: BTreeMap<Key, HLCTimestamp>,
    /// Wall-clock time when this transaction was created.
    pub created_at: Instant,
    /// Max duration before auto-abort.
    pub timeout: Duration,
}

impl Transaction {
    /// Check if this transaction has exceeded its timeout.
    pub fn is_expired(&self) -> bool {
        self.state == TxnState::Active && self.created_at.elapsed() > self.timeout
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_txn(timeout: Duration) -> Transaction {
        Transaction {
            id: TxnId::new(1),
            state: TxnState::Active,
            read_ts: HLCTimestamp::new(1000, 0),
            commit_ts: None,
            write_buffer: BTreeMap::new(),
            read_set: BTreeMap::new(),
            created_at: Instant::now(),
            timeout,
        }
    }

    #[test]
    fn test_not_expired_within_timeout() {
        let txn = make_txn(Duration::from_secs(30));
        assert!(!txn.is_expired());
    }

    #[test]
    fn test_expired_after_timeout() {
        let txn = Transaction {
            id: TxnId::new(2),
            state: TxnState::Active,
            read_ts: HLCTimestamp::new(1000, 0),
            commit_ts: None,
            write_buffer: BTreeMap::new(),
            read_set: BTreeMap::new(),
            created_at: Instant::now() - Duration::from_secs(60),
            timeout: Duration::from_secs(30),
        };
        assert!(txn.is_expired());
    }

    #[test]
    fn test_committed_not_expired() {
        let txn = Transaction {
            id: TxnId::new(3),
            state: TxnState::Committed,
            read_ts: HLCTimestamp::new(1000, 0),
            commit_ts: Some(HLCTimestamp::new(2000, 0)),
            write_buffer: BTreeMap::new(),
            read_set: BTreeMap::new(),
            created_at: Instant::now() - Duration::from_secs(60),
            timeout: Duration::from_secs(30),
        };
        // Even though time has elapsed, committed txn is not "expired"
        assert!(!txn.is_expired());
    }

    #[test]
    fn test_write_intent_with_value() {
        let intent = WriteIntent {
            value: Some(Arc::new(Value::Int(42))),
            ttl: None,
        };
        assert!(intent.value.is_some());
    }

    #[test]
    fn test_write_intent_tombstone() {
        let intent = WriteIntent {
            value: None,
            ttl: None,
        };
        assert!(intent.value.is_none());
    }
}
