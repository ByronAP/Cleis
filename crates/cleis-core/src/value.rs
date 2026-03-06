//! Core value type for the Cleis key-value store.
//!
//! [`Value`] is the fundamental data type stored in Cleis. It supports
//! primitives (bytes, integers, floats, booleans, null), collections
//! (lists, maps, sets, sorted sets), and append-only streams.
//!
//! All variants support MVCC versioning via the version chain in `cleis-mvcc`.

use bytes::Bytes;
use indexmap::IndexMap;
use ordered_float::OrderedFloat;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::HLCTimestamp;

// -- Memory overhead estimates for `approx_size()` --
// These are rough estimates of heap overhead for each container/allocation,
// used by the memory manager and eviction policy to track shard memory usage.
// Derived from std library internals on 64-bit platforms (Rust 1.85).

/// Heap overhead for a `Bytes` value: pointer (8) + length (8) + vtable/refcount (8) = 24.
const BYTES_HEAP_OVERHEAD: usize = 24;

/// Heap overhead for a `Vec` or `VecDeque`: pointer (8) + length (8) + capacity (8) = 24.
const VEC_HEAP_OVERHEAD: usize = 24;

/// Per-element overhead in a Vec: one machine word for the element pointer on heap.
const VEC_ELEMENT_OVERHEAD: usize = 8;

/// Per-entry overhead in an `IndexMap`: hash (8) + key pointer (8) + value pointer (8)
/// + index bookkeeping (8) = 32. IndexMap stores entries in a Vec plus a hash table.
const MAP_ENTRY_OVERHEAD: usize = 32;

/// Per-element overhead in a `BTreeSet`: B-tree node stores up to B keys with
/// (B+1) child pointers; amortized per-element: ~2 pointers (16) + key copy (8)
/// + node padding (8) = 32.
const BTREE_SET_ELEMENT_OVERHEAD: usize = 32;

/// Per-entry overhead in a `BTreeMap`: same as BTreeSet but with an additional
/// value slot per entry: 32 (BTreeSet) + value pointer (8) = 40.
const BTREE_MAP_ENTRY_OVERHEAD: usize = 40;

/// Fixed overhead for a `StreamEntry`: HLCTimestamp (8 packed u64) + IndexMap
/// empty shell (8) = 16. Field contents are counted separately.
const STREAM_ENTRY_FIXED_OVERHEAD: usize = 16;

/// The core value type stored in Cleis.
///
/// Supports primitive types, collections (List, Map, Set, Sorted Set), and Streams.
/// Implements `PartialEq` but not `Eq` because `Float` wraps `OrderedFloat` which
/// does implement `Eq`, but semantically floating-point equality can be surprising.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub enum Value {
    /// Raw byte buffer (the most common value type for simple GET/SET).
    Bytes(Bytes),
    /// Signed 64-bit integer, supporting atomic increment/decrement.
    Int(i64),
    /// IEEE 754 double wrapped in `OrderedFloat` for total ordering and hashing.
    Float(OrderedFloat<f64>),
    /// Boolean value.
    Bool(bool),
    /// Null / absence of value (distinct from a missing key).
    Null,
    /// Ordered list of values, supporting push/pop/index operations.
    List(Vec<Value>),
    /// Insertion-ordered string-keyed map, supporting field-level operations.
    Map(IndexMap<Bytes, Value>),
    /// Sorted set of unique byte members (no scores).
    Set(BTreeSet<Bytes>),
    /// Sorted set with floating-point scores for ranked queries.
    ZSet(BTreeMap<OrderedFloat<f64>, Bytes>),
    /// Append-only log with HLC-timestamped entries.
    Stream(VecDeque<StreamEntry>),
}

impl Value {
    /// Approximate memory size in bytes (for memory tracking and eviction).
    ///
    /// This is an estimate, not exact. It accounts for heap allocations and
    /// per-element overhead but not allocator fragmentation or alignment padding.
    /// Used by the `MemoryManager` (in `cleis-engine`) to enforce
    /// per-shard memory limits.
    pub fn approx_size(&self) -> usize {
        match self {
            Value::Bytes(b) => b.len() + BYTES_HEAP_OVERHEAD,
            Value::Int(_) => std::mem::size_of::<i64>(),
            Value::Float(_) => std::mem::size_of::<f64>(),
            Value::Bool(_) => std::mem::size_of::<bool>(),
            Value::Null => 0,
            Value::List(v) => {
                VEC_HEAP_OVERHEAD
                    + v.iter()
                        .map(|e| e.approx_size() + VEC_ELEMENT_OVERHEAD)
                        .sum::<usize>()
            }
            Value::Map(m) => {
                VEC_HEAP_OVERHEAD
                    + m.iter()
                        .map(|(k, v)| k.len() + v.approx_size() + MAP_ENTRY_OVERHEAD)
                        .sum::<usize>()
            }
            Value::Set(s) => {
                VEC_HEAP_OVERHEAD
                    + s.iter()
                        .map(|m| m.len() + BTREE_SET_ELEMENT_OVERHEAD)
                        .sum::<usize>()
            }
            Value::ZSet(z) => {
                VEC_HEAP_OVERHEAD
                    + z.values()
                        .map(|m| m.len() + BTREE_MAP_ENTRY_OVERHEAD)
                        .sum::<usize>()
            }
            Value::Stream(s) => {
                VEC_HEAP_OVERHEAD + s.iter().map(|e| e.approx_size()).sum::<usize>()
            }
        }
    }

    /// Returns the type name as a static string (for error messages and diagnostics).
    pub fn type_name(&self) -> &'static str {
        match self {
            Value::Bytes(_) => "bytes",
            Value::Int(_) => "int",
            Value::Float(_) => "float",
            Value::Bool(_) => "bool",
            Value::Null => "null",
            Value::List(_) => "list",
            Value::Map(_) => "map",
            Value::Set(_) => "set",
            Value::ZSet(_) => "zset",
            Value::Stream(_) => "stream",
        }
    }

    /// Try to borrow the inner map if this is a `Map` variant.
    ///
    /// Returns `None` for all other variants.
    pub fn as_map(&self) -> Option<&IndexMap<Bytes, Value>> {
        if let Value::Map(m) = self {
            Some(m)
        } else {
            None
        }
    }

    /// Try to borrow the inner list if this is a `List` variant.
    ///
    /// Returns `None` for all other variants.
    pub fn as_list(&self) -> Option<&Vec<Value>> {
        if let Value::List(l) = self {
            Some(l)
        } else {
            None
        }
    }

    /// Try to extract the inner integer if this is an `Int` variant.
    ///
    /// Returns `None` for all other variants.
    pub fn as_int(&self) -> Option<i64> {
        if let Value::Int(i) = self {
            Some(*i)
        } else {
            None
        }
    }

    /// Try to borrow the inner bytes if this is a `Bytes` variant.
    ///
    /// Returns `None` for all other variants.
    pub fn as_bytes(&self) -> Option<&Bytes> {
        if let Value::Bytes(b) = self {
            Some(b)
        } else {
            None
        }
    }

    /// Returns `true` if this value is `Null`.
    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }
}

/// A single entry in a [`Value::Stream`].
///
/// Each entry has an auto-assigned HLC timestamp as its ID and an
/// insertion-ordered map of field name/value pairs.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct StreamEntry {
    /// Auto-assigned monotonic ID (HLC timestamp at insertion time).
    pub id: HLCTimestamp,
    /// Fields in this stream entry (insertion-ordered).
    pub fields: IndexMap<Bytes, Value>,
}

impl StreamEntry {
    /// Approximate memory size in bytes.
    pub fn approx_size(&self) -> usize {
        STREAM_ENTRY_FIXED_OVERHEAD
            + self
                .fields
                .iter()
                .map(|(k, v)| k.len() + v.approx_size() + MAP_ENTRY_OVERHEAD)
                .sum::<usize>()
    }
}

impl std::fmt::Display for StreamEntry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} -> {{", self.id)?;
        let mut first = true;
        for (k, v) in &self.fields {
            if !first {
                write!(f, ", ")?;
            }
            first = false;
            let key_str = String::from_utf8_lossy(k);
            write!(f, "{}: {:?}", key_str, v)?;
        }
        write!(f, "}}")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_value_type_names() {
        assert_eq!(Value::Int(42).type_name(), "int");
        assert_eq!(Value::Null.type_name(), "null");
        assert_eq!(Value::Bytes(Bytes::from("hi")).type_name(), "bytes");
    }

    #[test]
    fn test_approx_size_nonzero() {
        let v = Value::Bytes(Bytes::from("hello world"));
        assert!(v.approx_size() > 0);

        let list = Value::List(vec![Value::Int(1), Value::Int(2)]);
        assert!(list.approx_size() > 16);
    }

    #[test]
    fn test_all_type_names() {
        assert_eq!(Value::Bytes(Bytes::new()).type_name(), "bytes");
        assert_eq!(Value::Int(0).type_name(), "int");
        assert_eq!(
            Value::Float(ordered_float::OrderedFloat(0.0)).type_name(),
            "float"
        );
        assert_eq!(Value::Bool(true).type_name(), "bool");
        assert_eq!(Value::Null.type_name(), "null");
        assert_eq!(Value::List(vec![]).type_name(), "list");
        assert_eq!(Value::Map(indexmap::IndexMap::new()).type_name(), "map");
        assert_eq!(
            Value::Set(std::collections::BTreeSet::new()).type_name(),
            "set"
        );
        assert_eq!(
            Value::ZSet(std::collections::BTreeMap::new()).type_name(),
            "zset"
        );
        assert_eq!(
            Value::Stream(std::collections::VecDeque::new()).type_name(),
            "stream"
        );
    }

    #[test]
    fn test_as_map_some() {
        let map = Value::Map(indexmap::IndexMap::new());
        assert!(map.as_map().is_some());
    }

    #[test]
    fn test_as_map_none() {
        assert!(Value::Int(42).as_map().is_none());
    }

    #[test]
    fn test_as_list_some() {
        let list = Value::List(vec![Value::Int(1)]);
        assert!(list.as_list().is_some());
        assert_eq!(list.as_list().unwrap().len(), 1);
    }

    #[test]
    fn test_as_list_none() {
        assert!(Value::Null.as_list().is_none());
    }

    #[test]
    fn test_as_int() {
        assert_eq!(Value::Int(42).as_int(), Some(42));
        assert_eq!(Value::Null.as_int(), None);
    }

    #[test]
    fn test_as_bytes() {
        let v = Value::Bytes(Bytes::from("hello"));
        assert!(v.as_bytes().is_some());
        assert_eq!(Value::Null.as_bytes(), None);
    }

    #[test]
    fn test_is_null() {
        assert!(Value::Null.is_null());
        assert!(!Value::Int(0).is_null());
    }

    #[test]
    fn test_approx_size_map() {
        let mut m = indexmap::IndexMap::new();
        m.insert(Bytes::from("key"), Value::Int(42));
        let v = Value::Map(m);
        assert!(v.approx_size() > 24);
    }

    #[test]
    fn test_approx_size_null_and_bool() {
        assert_eq!(Value::Null.approx_size(), 0);
        assert_eq!(
            Value::Bool(false).approx_size(),
            std::mem::size_of::<bool>()
        );
    }

    #[test]
    fn test_stream_entry_approx_size() {
        let entry = StreamEntry {
            id: HLCTimestamp::new(1000, 0),
            fields: indexmap::IndexMap::new(),
        };
        assert!(entry.approx_size() >= STREAM_ENTRY_FIXED_OVERHEAD);
    }
}
