//! Secondary index implementations: Hash, BTree, and FullText.
//!
//! Each index type implements the [`SecondaryIndex`] trait, supporting insert,
//! remove, and lookup operations. Indexes are managed by the [`IndexRegistry`](crate::IndexRegistry)
//! and updated on every write that touches an indexed field.

use cleis_core::{Key, Value};
use dashmap::DashMap;
use parking_lot::RwLock;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};

/// Index type.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum IndexType {
    Hash,
    BTree,
    FullText,
}

/// A comparable wrapper around Value for BTree index keys.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub enum OrdValue {
    Int(i64),
    Float(ordered_float::OrderedFloat<f64>),
    Bytes(bytes::Bytes),
    Bool(bool),
    Null,
}

impl OrdValue {
    /// Convert a cleis Value to an OrdValue (for indexing).
    pub fn from_value(v: &Value) -> Option<Self> {
        match v {
            Value::Int(i) => Some(OrdValue::Int(*i)),
            Value::Float(f) => Some(OrdValue::Float(*f)),
            Value::Bytes(b) => Some(OrdValue::Bytes(b.clone())),
            Value::Bool(b) => Some(OrdValue::Bool(*b)),
            Value::Null => Some(OrdValue::Null),
            _ => None, // Collections are not indexable
        }
    }
}

/// Secondary index trait.
pub trait SecondaryIndex: Send + Sync {
    /// Name of this index.
    fn name(&self) -> &str;
    /// Type of this index.
    fn index_type(&self) -> IndexType;
    /// The field path this index covers, as a string.
    fn field_path(&self) -> &str;

    /// Insert a key with the given field value into the index.
    fn insert(&self, key: &Key, field_value: &Value);
    /// Remove a key with the given field value from the index.
    fn remove(&self, key: &Key, field_value: &Value);
    /// Lookup keys matching an equality value.
    fn lookup_eq(&self, value: &Value) -> Vec<Key>;
    /// Lookup keys in a range [low, high] (BTree only; Hash returns empty).
    fn lookup_range(&self, low: Option<&Value>, high: Option<&Value>) -> Vec<Key>;
    /// Approximate cardinality.
    fn estimated_cardinality(&self) -> u64;
}

/// HASH index: DashMap<u64, Vec<Key>>
///
/// O(1) equality lookup, cannot do range scans.
pub struct HashIndex {
    name: String,
    field_path: String,
    data: DashMap<u64, Vec<Key>>,
    count: AtomicU64,
}

impl HashIndex {
    pub fn new(name: String, field_path: String) -> Self {
        HashIndex {
            name,
            field_path,
            data: DashMap::new(),
            count: AtomicU64::new(0),
        }
    }

    fn hash_value(v: &Value) -> u64 {
        use std::hash::{Hash, Hasher};
        let mut hasher = ahash::AHasher::default();
        match v {
            Value::Int(i) => i.hash(&mut hasher),
            Value::Float(f) => f.hash(&mut hasher),
            Value::Bytes(b) => b.hash(&mut hasher),
            Value::Bool(b) => b.hash(&mut hasher),
            Value::Null => 0u8.hash(&mut hasher),
            _ => return 0,
        }
        hasher.finish()
    }
}

impl SecondaryIndex for HashIndex {
    fn name(&self) -> &str {
        &self.name
    }

    fn index_type(&self) -> IndexType {
        IndexType::Hash
    }

    fn field_path(&self) -> &str {
        &self.field_path
    }

    fn insert(&self, key: &Key, field_value: &Value) {
        let h = Self::hash_value(field_value);
        self.data.entry(h).or_default().push(key.clone());
        self.count.fetch_add(1, Ordering::Relaxed);
    }

    fn remove(&self, key: &Key, field_value: &Value) {
        let h = Self::hash_value(field_value);
        if let Some(mut entry) = self.data.get_mut(&h) {
            entry.retain(|k| k != key);
            if entry.is_empty() {
                drop(entry);
                self.data.remove(&h);
            }
        }
        self.count.fetch_sub(1, Ordering::Relaxed);
    }

    fn lookup_eq(&self, value: &Value) -> Vec<Key> {
        let h = Self::hash_value(value);
        self.data
            .get(&h)
            .map(|entry| entry.clone())
            .unwrap_or_default()
    }

    fn lookup_range(&self, _low: Option<&Value>, _high: Option<&Value>) -> Vec<Key> {
        vec![] // Hash indexes cannot do range scans
    }

    fn estimated_cardinality(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }
}

/// BTREE index: RwLock<BTreeMap<OrdValue, BTreeSet<Key>>>
///
/// O(log N) range scan, sorted iteration.
pub struct BTreeIndex {
    name: String,
    field_path: String,
    data: RwLock<BTreeMap<OrdValue, BTreeSet<Key>>>,
    count: AtomicU64,
}

impl BTreeIndex {
    pub fn new(name: String, field_path: String) -> Self {
        BTreeIndex {
            name,
            field_path,
            data: RwLock::new(BTreeMap::new()),
            count: AtomicU64::new(0),
        }
    }
}

impl SecondaryIndex for BTreeIndex {
    fn name(&self) -> &str {
        &self.name
    }

    fn index_type(&self) -> IndexType {
        IndexType::BTree
    }

    fn field_path(&self) -> &str {
        &self.field_path
    }

    fn insert(&self, key: &Key, field_value: &Value) {
        if let Some(ord) = OrdValue::from_value(field_value) {
            let mut data = self.data.write();
            data.entry(ord).or_default().insert(key.clone());
            self.count.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn remove(&self, key: &Key, field_value: &Value) {
        if let Some(ord) = OrdValue::from_value(field_value) {
            let mut data = self.data.write();
            if let Some(set) = data.get_mut(&ord) {
                set.remove(key);
                if set.is_empty() {
                    data.remove(&ord);
                }
            }
            self.count.fetch_sub(1, Ordering::Relaxed);
        }
    }

    fn lookup_eq(&self, value: &Value) -> Vec<Key> {
        if let Some(ord) = OrdValue::from_value(value) {
            let data = self.data.read();
            data.get(&ord)
                .map(|set| set.iter().cloned().collect())
                .unwrap_or_default()
        } else {
            vec![]
        }
    }

    fn lookup_range(&self, low: Option<&Value>, high: Option<&Value>) -> Vec<Key> {
        let data = self.data.read();

        let low_bound = low
            .and_then(OrdValue::from_value)
            .map(std::ops::Bound::Included)
            .unwrap_or(std::ops::Bound::Unbounded);

        let high_bound = high
            .and_then(OrdValue::from_value)
            .map(std::ops::Bound::Included)
            .unwrap_or(std::ops::Bound::Unbounded);

        let mut result = Vec::new();
        for (_, keys) in data.range((low_bound, high_bound)) {
            result.extend(keys.iter().cloned());
        }
        result
    }

    fn estimated_cardinality(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }
}

/// FULLTEXT index: inverted index mapping normalized tokens to keys.
///
/// Tokenizes string-typed field values (split on non-alphanumeric, lowercased)
/// and builds a token → key set mapping. Supports single-token and multi-token
/// AND search via the [`search()`](FullTextIndex::search) method.
pub struct FullTextIndex {
    name: String,
    field_path: String,
    /// Inverted index: lowercase token → set of keys containing that token.
    data: RwLock<std::collections::HashMap<String, BTreeSet<Key>>>,
    count: AtomicU64,
}

impl FullTextIndex {
    pub fn new(name: String, field_path: String) -> Self {
        FullTextIndex {
            name,
            field_path,
            data: RwLock::new(std::collections::HashMap::new()),
            count: AtomicU64::new(0),
        }
    }

    /// Tokenize a string: split on non-alphanumeric characters, lowercase each token.
    fn tokenize(s: &str) -> Vec<String> {
        s.split(|c: char| !c.is_alphanumeric())
            .filter(|t| !t.is_empty())
            .map(|t| t.to_lowercase())
            .collect()
    }

    /// Extract a string from a Value for tokenization.
    fn extract_str(v: &Value) -> Option<String> {
        match v {
            Value::Bytes(b) => std::str::from_utf8(b).ok().map(|s| s.to_string()),
            _ => None,
        }
    }

    /// Multi-token AND search: returns keys containing ALL query tokens.
    pub fn search(&self, query: &str) -> Vec<Key> {
        let tokens = Self::tokenize(query);
        if tokens.is_empty() {
            return vec![];
        }

        let data = self.data.read();

        // Get candidate set from first token, then intersect with remaining
        let mut iter = tokens.iter();
        let first = iter.next().unwrap();
        let mut result: BTreeSet<Key> = data
            .get(first)
            .cloned()
            .unwrap_or_default();

        for token in iter {
            if let Some(keys) = data.get(token) {
                result = result.intersection(keys).cloned().collect();
            } else {
                return vec![]; // Token not found — AND fails
            }
        }

        result.into_iter().collect()
    }
}

impl SecondaryIndex for FullTextIndex {
    fn name(&self) -> &str {
        &self.name
    }

    fn index_type(&self) -> IndexType {
        IndexType::FullText
    }

    fn field_path(&self) -> &str {
        &self.field_path
    }

    fn insert(&self, key: &Key, field_value: &Value) {
        if let Some(s) = Self::extract_str(field_value) {
            let tokens = Self::tokenize(&s);
            let mut data = self.data.write();
            for token in tokens {
                data.entry(token).or_default().insert(key.clone());
            }
            self.count.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn remove(&self, key: &Key, field_value: &Value) {
        if let Some(s) = Self::extract_str(field_value) {
            let tokens = Self::tokenize(&s);
            let mut data = self.data.write();
            for token in tokens {
                if let Some(keys) = data.get_mut(&token) {
                    keys.remove(key);
                    if keys.is_empty() {
                        data.remove(&token);
                    }
                }
            }
            self.count.fetch_sub(1, Ordering::Relaxed);
        }
    }

    fn lookup_eq(&self, value: &Value) -> Vec<Key> {
        // For full-text, lookup_eq treats the value as a single-token search
        if let Some(s) = Self::extract_str(value) {
            self.search(&s)
        } else {
            vec![]
        }
    }

    fn lookup_range(&self, _low: Option<&Value>, _high: Option<&Value>) -> Vec<Key> {
        vec![] // Full-text indexes cannot do range scans
    }

    fn estimated_cardinality(&self) -> u64 {
        self.count.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn test_hash_index_insert_lookup() {
        let idx = HashIndex::new("idx_name".to_string(), "$.name".to_string());
        let key = Key::parse("users:alice");
        let val = Value::Bytes(Bytes::from("alice"));

        idx.insert(&key, &val);
        let results = idx.lookup_eq(&val);
        assert_eq!(results.len(), 1);
        assert_eq!(results[0], key);
    }

    #[test]
    fn test_hash_index_remove() {
        let idx = HashIndex::new("idx_name".to_string(), "$.name".to_string());
        let key = Key::parse("users:alice");
        let val = Value::Bytes(Bytes::from("alice"));

        idx.insert(&key, &val);
        idx.remove(&key, &val);
        let results = idx.lookup_eq(&val);
        assert!(results.is_empty());
    }

    #[test]
    fn test_btree_index_range() {
        let idx = BTreeIndex::new("idx_age".to_string(), "$.age".to_string());

        idx.insert(&Key::parse("u:alice"), &Value::Int(30));
        idx.insert(&Key::parse("u:bob"), &Value::Int(20));
        idx.insert(&Key::parse("u:charlie"), &Value::Int(40));
        idx.insert(&Key::parse("u:diana"), &Value::Int(25));

        // Range [25, 35]
        let results = idx.lookup_range(Some(&Value::Int(25)), Some(&Value::Int(35)));
        assert_eq!(results.len(), 2); // alice (30) and diana (25)
    }

    #[test]
    fn test_btree_index_eq() {
        let idx = BTreeIndex::new("idx_age".to_string(), "$.age".to_string());

        idx.insert(&Key::parse("u:alice"), &Value::Int(30));
        idx.insert(&Key::parse("u:bob"), &Value::Int(20));

        let results = idx.lookup_eq(&Value::Int(30));
        assert_eq!(results.len(), 1);
        assert_eq!(results[0], Key::parse("u:alice"));
    }

    #[test]
    fn test_hash_index_no_range() {
        let idx = HashIndex::new("idx_name".to_string(), "$.name".to_string());
        idx.insert(&Key::parse("u:alice"), &Value::Bytes(Bytes::from("alice")));
        let results = idx.lookup_range(None, None);
        assert!(results.is_empty()); // Hash can't do ranges
    }

    #[test]
    fn test_fulltext_index_insert_search() {
        let idx = FullTextIndex::new("ft_bio".to_string(), "$.bio".to_string());
        let k1 = Key::parse("u:alice");
        let k2 = Key::parse("u:bob");

        idx.insert(&k1, &Value::Bytes(Bytes::from("loves Rust programming")));
        idx.insert(&k2, &Value::Bytes(Bytes::from("enjoys Python programming")));

        // Single token
        let results = idx.search("programming");
        assert_eq!(results.len(), 2);

        // Case-insensitive
        let results = idx.search("RUST");
        assert_eq!(results.len(), 1);

        // Multi-token AND
        let results = idx.search("python programming");
        assert_eq!(results.len(), 1);
        assert_eq!(results[0], k2);
    }

    #[test]
    fn test_fulltext_index_remove() {
        let idx = FullTextIndex::new("ft_bio".to_string(), "$.bio".to_string());
        let k1 = Key::parse("u:alice");
        let val = Value::Bytes(Bytes::from("loves Rust"));

        idx.insert(&k1, &val);
        assert_eq!(idx.search("rust").len(), 1);

        idx.remove(&k1, &val);
        assert!(idx.search("rust").is_empty());
    }

    #[test]
    fn test_fulltext_lookup_eq() {
        let idx = FullTextIndex::new("ft_bio".to_string(), "$.bio".to_string());
        let k1 = Key::parse("u:alice");
        idx.insert(&k1, &Value::Bytes(Bytes::from("hello world")));

        // lookup_eq uses the value as a single token search
        let results = idx.lookup_eq(&Value::Bytes(Bytes::from("hello")));
        assert_eq!(results.len(), 1);
    }
}
