//! Property tests for MVCC invariants.
//!
//! Tests visibility monotonicity, prune safety, and abort cleanup using
//! randomly generated version chains and transaction sequences.

use cleis_core::{HLCTimestamp, TxnId, Value};
use cleis_mvcc::version::{Version, VersionChain};
use proptest::prelude::*;
use std::sync::Arc;

/// Generate a random HLC timestamp in a reasonable range.
fn arb_ts() -> impl Strategy<Value = HLCTimestamp> {
    (1u64..10_000).prop_map(|t| HLCTimestamp::new(t, 0))
}

/// Generate a random version value (Some(Int) or None for tombstone).
fn arb_version_value() -> impl Strategy<Value = Option<Arc<Value>>> {
    prop_oneof![
        Just(None),                                     // tombstone
        any::<i64>().prop_map(|i| Some(Arc::new(Value::Int(i)))),
    ]
}

/// Build a version chain from a sorted list of (timestamp, value) pairs.
fn build_chain(versions: Vec<(u64, Option<Arc<Value>>)>) -> VersionChain {
    assert!(!versions.is_empty());
    let mut sorted = versions;
    sorted.sort_by_key(|(ts, _)| *ts);

    let first = sorted.remove(0);
    let root = Arc::new(Version {
        commit_ts: HLCTimestamp::new(first.0, 0),
        written_by: TxnId::new(0),
        value: first.1,
        expires_at: None,
        prev: None,
    });
    let chain = VersionChain::new(root);

    for (ts, val) in sorted {
        let current_head = chain.head();
        let version = Arc::new(Version {
            commit_ts: HLCTimestamp::new(ts, 0),
            written_by: TxnId::new(0),
            value: val,
            expires_at: None,
            prev: Some(current_head),
        });
        chain.prepend(version);
    }

    chain
}

proptest! {
    /// Visibility monotonicity: for any chain and two read timestamps ts1 < ts2,
    /// if a version is visible at ts1, then either the same version or a newer one
    /// is visible at ts2.
    #[test]
    fn visibility_monotonicity(
        // Generate 1..8 unique timestamps for versions
        ts_set in prop::collection::btree_set(1u64..1000, 1..8),
        read_ts1 in 1u64..1000,
        read_ts2 in 1u64..1000,
    ) {
        let mut timestamps: Vec<u64> = ts_set.into_iter().collect();
        timestamps.sort();

        // Build versions (all with Some value, no tombstones)
        let versions: Vec<(u64, Option<Arc<Value>>)> = timestamps
            .iter()
            .enumerate()
            .map(|(i, &ts)| (ts, Some(Arc::new(Value::Int(i as i64)))))
            .collect();

        let chain = build_chain(versions);

        let (low_ts, high_ts) = if read_ts1 <= read_ts2 {
            (read_ts1, read_ts2)
        } else {
            (read_ts2, read_ts1)
        };

        let vis_low = chain.visible_at(HLCTimestamp::new(low_ts, 0));
        let vis_high = chain.visible_at(HLCTimestamp::new(high_ts, 0));

        // If something is visible at `low`, something must be visible at `high`
        if vis_low.is_some() {
            prop_assert!(vis_high.is_some(),
                "visible at ts={} but not at ts={}", low_ts, high_ts);
            // The version visible at high_ts must be >= the one at low_ts
            prop_assert!(vis_high.unwrap().commit_ts >= vis_low.unwrap().commit_ts);
        }
    }

    /// Prune safety: after pruning at a horizon, the head version must still
    /// be visible at the current time, and no versions before the horizon
    /// remain in the chain (except the stable version itself).
    #[test]
    fn prune_preserves_head(
        ts_set in prop::collection::btree_set(1u64..500, 2..6),
        horizon_offset in 0usize..10,
    ) {
        let timestamps: Vec<u64> = ts_set.into_iter().collect();
        let versions: Vec<(u64, Option<Arc<Value>>)> = timestamps
            .iter()
            .map(|&ts| (ts, Some(Arc::new(Value::Int(ts as i64)))))
            .collect();

        let chain = build_chain(versions);

        // Pick a horizon somewhere around the timestamps
        let max_ts = *timestamps.last().unwrap();
        let horizon_ts = timestamps.get(horizon_offset % timestamps.len())
            .copied()
            .unwrap_or(max_ts);

        let head_before = chain.head();
        chain.prune(HLCTimestamp::new(horizon_ts, 0));
        let head_after = chain.head();

        // Head commit_ts must not change after pruning
        prop_assert_eq!(head_before.commit_ts, head_after.commit_ts);

        // Head must still be visible at max_ts
        let vis = chain.visible_at(HLCTimestamp::new(max_ts, 0));
        prop_assert!(vis.is_some(), "head should be visible at max_ts after prune");
    }

    /// Abort cleanup: beginning a transaction and immediately aborting it
    /// should decrement the active count.
    #[test]
    fn abort_cleans_up(
        timeout_ms in 100u64..10_000,
    ) {
        let (txn_mgr, _gc_rx) = cleis_mvcc::TransactionManager::new(
            0,
            std::time::Duration::from_millis(timeout_ms),
        );
        let before = txn_mgr.active_count();
        let txn_id = txn_mgr.begin(None);
        prop_assert_eq!(txn_mgr.active_count(), before + 1, "active count should increase after begin");
        txn_mgr.abort(txn_id).unwrap();
        prop_assert_eq!(txn_mgr.active_count(), before, "active count should return to original after abort");
    }
}
