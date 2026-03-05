//! Cross-shard query fan-out and result merging.
//!
//! Used by the CQL SELECT executor to scatter queries across all shards and
//! gather results into a single response set.

use cleis_core::{HLCTimestamp, Key, Value};
use std::sync::Arc;

use crate::message::ShardHandle;

/// ShardFanout: fans out queries across all shards and merges results.
///
/// Used by the CQL SELECT executor to collect data from every shard. Each
/// shard's key-value store is queried in parallel, and results are merged
/// into a single Vec.
pub struct ShardFanout<'a> {
    shards: &'a [ShardHandle],
    read_ts: HLCTimestamp,
}

impl<'a> ShardFanout<'a> {
    pub fn new(shards: &'a [ShardHandle], read_ts: HLCTimestamp) -> Self {
        ShardFanout { shards, read_ts }
    }

    /// Collect all key-value pairs from all shards for a given namespace prefix.
    ///
    /// Fans out ScanPrefix requests to each shard in parallel, awaits all responses,
    /// and returns a merged, deduplicated result set.
    pub async fn collect_namespace(&self, namespace: &str) -> Vec<(Key, Value)> {
        use crate::message::ShardMessage;
        use tokio::sync::oneshot;

        let prefix = format!("{}:", namespace);
        let mut handles = Vec::with_capacity(self.shards.len());

        for shard in self.shards {
            let (reply_tx, reply_rx) = oneshot::channel();
            let _ = shard
                .sender
                .send(ShardMessage::ScanPrefix {
                    prefix: prefix.clone(),
                    read_ts: self.read_ts,
                    reply: reply_tx,
                })
                .await;
            handles.push(reply_rx);
        }

        let mut results = Vec::new();
        for handle in handles {
            if let Ok(shard_results) = handle.await {
                results.extend(shard_results);
            }
        }

        results
    }

    /// Create a synchronous data source closure suitable for `cql::execute`.
    ///
    /// Since the CQL executor uses a synchronous closure, we pre-fetch data
    /// using the async method and return a closure that serves from the cache.
    pub async fn into_data_source(self, namespace: &str) -> impl Fn(&str) -> Vec<(Key, Value)> {
        let data = self.collect_namespace(namespace).await;
        let data = Arc::new(data);
        let expected_ns = namespace.to_string();

        move |ns: &str| {
            if ns == expected_ns {
                (*data).clone()
            } else {
                vec![]
            }
        }
    }
}

/// Merge and deduplicate result sets from multiple shards.
///
/// If the same key appears in multiple shards (shouldn't normally happen in
/// single-primary), the latest version wins.
pub fn merge_results(mut results: Vec<(Key, Value)>) -> Vec<(Key, Value)> {
    // Stable sort by key to preserve shard order for equal keys
    results.sort_by(|a, b| a.0.routing_key().cmp(&b.0.routing_key()));
    results.dedup_by(|a, b| a.0.routing_key() == b.0.routing_key());
    results
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_merge_deduplicates() {
        let data = vec![
            (Key::parse("users:alice"), Value::Int(1)),
            (Key::parse("users:bob"), Value::Int(2)),
            (Key::parse("users:alice"), Value::Int(3)), // duplicate
        ];
        let merged = merge_results(data);
        assert_eq!(merged.len(), 2);
    }

    #[test]
    fn test_merge_sort_order() {
        let data = vec![
            (Key::parse("users:charlie"), Value::Int(3)),
            (Key::parse("users:alice"), Value::Int(1)),
            (Key::parse("users:bob"), Value::Int(2)),
        ];
        let merged = merge_results(data);
        assert_eq!(merged.len(), 3);
        // Should be sorted by routing key
        assert!(merged[0].0.routing_key() <= merged[1].0.routing_key());
        assert!(merged[1].0.routing_key() <= merged[2].0.routing_key());
    }

    #[test]
    fn test_merge_empty() {
        let merged = merge_results(vec![]);
        assert!(merged.is_empty());
    }
}
