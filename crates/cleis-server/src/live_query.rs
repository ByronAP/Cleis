//! Live query registry for continuous SUBSCRIBE streams.
//!
//! The [`LiveQueryRegistry`] manages active CQL subscriptions. When a client
//! issues a SUBSCRIBE command, the parsed query is registered here. On every
//! write event broadcast from the engine, the registry evaluates each active
//! subscription's predicate against the written key/value and pushes matching
//! results to the client's stream.

use cleis_cql::{Expr, SelectStmt};
use cleis_core::{Key, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use tokio::sync::mpsc;

/// A write event broadcast from the engine after every committed write.
#[derive(Debug, Clone)]
pub struct WriteEvent {
    /// The collection prefix (derived from key namespace).
    pub collection: String,
    /// The key that was written.
    pub key: Key,
    /// The new value (`None` for deletes / tombstones).
    pub value: Option<Arc<Value>>,
    /// Commit timestamp.
    pub commit_ts: u64,
}

/// Unique subscription identifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct SubscriptionId(pub u64);

/// An active live subscription, tracking a parsed query and a channel to push
/// matching write events to the client's stream.
struct LiveSubscription {
    /// The parsed SELECT statement used for predicate evaluation.
    select: SelectStmt,
    /// The collection this subscription watches.
    collection: String,
    /// Channel to push matching write events to the client.
    sender: mpsc::Sender<WriteEvent>,
}

/// Registry of all active live query subscriptions.
///
/// Thread-safe: uses `RwLock<HashMap>` for concurrent subscription management.
pub struct LiveQueryRegistry {
    subscriptions: RwLock<HashMap<u64, LiveSubscription>>,
    next_id: AtomicU64,
}

impl Default for LiveQueryRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl LiveQueryRegistry {
    /// Create a new, empty registry.
    pub fn new() -> Self {
        LiveQueryRegistry {
            subscriptions: RwLock::new(HashMap::new()),
            next_id: AtomicU64::new(1),
        }
    }

    /// Register a new subscription. Returns the subscription ID and a receiver
    /// channel that the client handler should read from to push events.
    ///
    /// `buffer_size` controls the channel capacity; if the client is slow,
    /// events will be dropped when the buffer is full.
    pub fn register(
        &self,
        select: SelectStmt,
        collection: String,
        buffer_size: usize,
    ) -> (SubscriptionId, mpsc::Receiver<WriteEvent>) {
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::channel(buffer_size);
        let mut map = self.subscriptions.write().unwrap();
        map.insert(
            id,
            LiveSubscription {
                select,
                collection,
                sender: tx,
            },
        );
        (SubscriptionId(id), rx)
    }

    /// Remove a subscription by ID. Returns `true` if it was found and removed.
    pub fn unregister(&self, id: SubscriptionId) -> bool {
        let mut map = self.subscriptions.write().unwrap();
        map.remove(&id.0).is_some()
    }

    /// Evaluate a write event against all active subscriptions.
    ///
    /// For each subscription whose collection matches and whose WHERE predicate
    /// evaluates to `true` for the written value, the event is forwarded to
    /// the subscription's channel. If the channel is full or closed, the
    /// subscription is silently removed.
    pub async fn notify_write(&self, event: WriteEvent) {
        // Snapshot subscription data under a brief read-lock
        let snapshot: Vec<(u64, String, Option<Expr>, mpsc::Sender<WriteEvent>)> = {
            let map = self.subscriptions.read().unwrap();
            map.iter()
                .map(|(&id, sub)| {
                    (
                        id,
                        sub.collection.clone(),
                        sub.select.predicate.clone(),
                        sub.sender.clone(),
                    )
                })
                .collect()
        };

        let mut to_remove: Vec<u64> = Vec::new();

        for (id, collection, predicate, sender) in snapshot {
            // Collection filter: skip if this write is for a different collection
            if collection != event.collection {
                continue;
            }

            // Evaluate the WHERE predicate (if any) against the written value
            let predicate_matches = if let Some(ref expr) = predicate {
                match event.value {
                    Some(ref arc_val) => expr.evaluate(arc_val),
                    None => false, // Tombstone doesn't match predicates
                }
            } else {
                true // No filter = match everything
            };

            if predicate_matches {
                if sender.try_send(event.clone()).is_err() {
                    to_remove.push(id);
                }
            }
        }

        // Clean up dead subscriptions
        if !to_remove.is_empty() {
            let mut map = self.subscriptions.write().unwrap();
            for id in to_remove {
                map.remove(&id);
            }
        }
    }

    /// Number of active subscriptions.
    pub fn len(&self) -> usize {
        self.subscriptions.read().unwrap().len()
    }

    /// Whether there are no active subscriptions.
    pub fn is_empty(&self) -> bool {
        self.subscriptions.read().unwrap().is_empty()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[tokio::test]
    async fn test_register_and_unregister() {
        let registry = LiveQueryRegistry::new();
        let select = SelectStmt {
            collection: "users".to_string(),
            fields: cleis_cql::FieldList::All,
            predicate: None,
            order_by: None,
            limit: None,
            as_of: None,
        };

        let (id, _rx) = registry.register(select, "users".to_string(), 16);
        assert_eq!(registry.len(), 1);

        assert!(registry.unregister(id));
        assert!(registry.is_empty());
    }

    #[tokio::test]
    async fn test_notify_write_matches() {
        let registry = LiveQueryRegistry::new();
        let select = SelectStmt {
            collection: "users".to_string(),
            fields: cleis_cql::FieldList::All,
            predicate: None, // No filter = match everything
            order_by: None,
            limit: None,
            as_of: None,
        };

        let (_id, mut rx) = registry.register(select, "users".to_string(), 16);

        let event = WriteEvent {
            collection: "users".to_string(),
            key: Key::parse("users:alice"),
            value: Some(Arc::new(Value::Bytes(Bytes::from("hello")))),
            commit_ts: 1000,
        };
        registry.notify_write(event).await;

        let received = rx.try_recv();
        assert!(received.is_ok());
        assert_eq!(received.unwrap().key, Key::parse("users:alice"));
    }

    #[tokio::test]
    async fn test_notify_write_different_collection() {
        let registry = LiveQueryRegistry::new();
        let select = SelectStmt {
            collection: "users".to_string(),
            fields: cleis_cql::FieldList::All,
            predicate: None,
            order_by: None,
            limit: None,
            as_of: None,
        };

        let (_id, mut rx) = registry.register(select, "users".to_string(), 16);

        let event = WriteEvent {
            collection: "posts".to_string(),
            key: Key::parse("posts:1"),
            value: Some(Arc::new(Value::Int(42))),
            commit_ts: 1000,
        };
        registry.notify_write(event).await;

        // Should NOT have received anything (different collection)
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn test_notify_write_tombstone_no_filter() {
        let registry = LiveQueryRegistry::new();
        let select = SelectStmt {
            collection: "users".to_string(),
            fields: cleis_cql::FieldList::All,
            predicate: None, // No filter = even tombstones match
            order_by: None,
            limit: None,
            as_of: None,
        };

        let (_id, mut rx) = registry.register(select, "users".to_string(), 16);

        let event = WriteEvent {
            collection: "users".to_string(),
            key: Key::parse("users:alice"),
            value: None, // Tombstone
            commit_ts: 1000,
        };
        registry.notify_write(event).await;

        // Tombstone should match (no filter)
        assert!(rx.try_recv().is_ok());
    }
}
