//! Fully-qualified key type for the Cleis key-value store.
//!
//! A [`Key`] combines a namespace (the CQL "collection") with a raw key,
//! enabling namespace-based routing and CQL `FROM` clause resolution.

use bytes::Bytes;
use serde::{Deserialize, Serialize};

/// The separator byte used between namespace and raw key in routing keys
/// and in the `"namespace:key"` parse format.
const NAMESPACE_SEPARATOR: u8 = b':';

/// The default namespace assigned when a key string contains no colon separator.
const DEFAULT_NAMESPACE: &[u8] = b"default";

/// Fully qualified key. The namespace acts as the "collection" in CQL.
///
/// Wire format: `namespace:raw` concatenated for shard routing hash.
///
/// # Ordering
///
/// Keys are ordered lexicographically by their [`routing_key()`](Key::routing_key)
/// representation (`namespace:raw`). This ordering is used for deadlock-free
/// lock acquisition during transaction commit.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Key {
    /// Namespace / collection name (e.g., "users", "sessions").
    /// Used by CQL `FROM` clause to identify the collection.
    pub namespace: Bytes,
    /// The actual key within the namespace.
    pub raw: Bytes,
}

impl Key {
    /// Create a new key from namespace and raw key bytes.
    ///
    /// Both parameters accept anything convertible to `Bytes` (e.g., `&str`,
    /// `String`, `Vec<u8>`).
    pub fn new(namespace: impl Into<Bytes>, raw: impl Into<Bytes>) -> Self {
        Key {
            namespace: namespace.into(),
            raw: raw.into(),
        }
    }

    /// Parse a key from the `"namespace:key"` string format.
    ///
    /// If the string contains a colon, everything before the first colon is
    /// treated as the namespace and everything after as the raw key. If there
    /// is no colon, the key is placed in the `"default"` namespace.
    ///
    /// # Examples
    ///
    /// ```
    /// # use cleis_core::Key;
    /// let key = Key::parse("users:alice");
    /// assert_eq!(key.namespace, "users");
    /// assert_eq!(key.raw, "alice");
    ///
    /// let key = Key::parse("simple");
    /// assert_eq!(key.namespace, "default");
    /// ```
    pub fn parse(s: &str) -> Self {
        if let Some((ns, raw)) = s.split_once(NAMESPACE_SEPARATOR as char) {
            Key {
                namespace: Bytes::copy_from_slice(ns.as_bytes()),
                raw: Bytes::copy_from_slice(raw.as_bytes()),
            }
        } else {
            Key {
                namespace: Bytes::from_static(DEFAULT_NAMESPACE),
                raw: Bytes::copy_from_slice(s.as_bytes()),
            }
        }
    }

    /// Produce the combined byte representation used for shard routing hash.
    ///
    /// Format: `<namespace>:<raw>`. This is also the representation used for
    /// global lock ordering during transaction commit (keys are sorted by
    /// their routing key to prevent deadlocks).
    pub fn routing_key(&self) -> Vec<u8> {
        let mut buf = Vec::with_capacity(self.namespace.len() + 1 + self.raw.len());
        buf.extend_from_slice(&self.namespace);
        buf.push(NAMESPACE_SEPARATOR);
        buf.extend_from_slice(&self.raw);
        buf
    }
}

impl std::fmt::Display for Key {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}{}{}",
            String::from_utf8_lossy(&self.namespace),
            NAMESPACE_SEPARATOR as char,
            String::from_utf8_lossy(&self.raw)
        )
    }
}

impl PartialOrd for Key {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Key {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Compare by namespace first, then raw key -- avoids allocating a
        // routing_key Vec on every comparison.
        self.namespace
            .cmp(&other.namespace)
            .then_with(|| self.raw.cmp(&other.raw))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_with_namespace() {
        let key = Key::parse("users:alice");
        assert_eq!(key.namespace, Bytes::from("users"));
        assert_eq!(key.raw, Bytes::from("alice"));
    }

    #[test]
    fn test_parse_without_namespace() {
        let key = Key::parse("mykey");
        assert_eq!(key.namespace, Bytes::from("default"));
        assert_eq!(key.raw, Bytes::from("mykey"));
    }

    #[test]
    fn test_routing_key() {
        let key = Key::new("ns", "k");
        assert_eq!(key.routing_key(), b"ns:k");
    }

    #[test]
    fn test_parse_empty_string() {
        let key = Key::parse("");
        assert_eq!(key.namespace, Bytes::from("default"));
        assert_eq!(key.raw, Bytes::from(""));
    }

    #[test]
    fn test_parse_multi_colon() {
        // Only the first colon should split
        let key = Key::parse("a:b:c");
        assert_eq!(key.namespace, Bytes::from("a"));
        assert_eq!(key.raw, Bytes::from("b:c"));
    }

    #[test]
    fn test_display() {
        let key = Key::new("users", "alice");
        assert_eq!(format!("{key}"), "users:alice");
    }

    #[test]
    fn test_ord_across_namespaces() {
        let a = Key::new("aaa", "z");
        let b = Key::new("bbb", "a");
        assert!(a < b, "keys should sort by namespace first");
    }

    #[test]
    fn test_ord_within_namespace() {
        let a = Key::new("ns", "alpha");
        let b = Key::new("ns", "beta");
        assert!(a < b);
    }

    #[test]
    fn test_new_constructor() {
        let key = Key::new("myns", "myraw");
        assert_eq!(key.namespace, Bytes::from("myns"));
        assert_eq!(key.raw, Bytes::from("myraw"));
    }
}
