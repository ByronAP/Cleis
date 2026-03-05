//! Registry for secondary indexes across all collections.
//!
//! The [`IndexRegistry`] manages the lifecycle of secondary indexes (create, drop, lookup)
//! and provides thread-safe access for concurrent index operations across shards.

use dashmap::DashMap;
use std::sync::Arc;

use crate::index::{BTreeIndex, FullTextIndex, HashIndex, IndexType, SecondaryIndex};

/// Registry of all secondary indexes in the system.
///
/// Keyed by `"collection:index_name"` to allow per-collection index management.
/// Also maintains a reverse index from `"collection:field_path"` to the index
/// for O(1) field-based lookups.
pub struct IndexRegistry {
    indexes: DashMap<String, Arc<dyn SecondaryIndex>>,
    /// Reverse index: `"collection:field_path"` → index key for O(1) field lookup.
    field_index: DashMap<String, String>,
}

impl Default for IndexRegistry {
    fn default() -> Self {
        Self::new()
    }
}

impl IndexRegistry {
    pub fn new() -> Self {
        IndexRegistry {
            indexes: DashMap::new(),
            field_index: DashMap::new(),
        }
    }

    /// Create a new index. Returns an error if the index already exists.
    pub fn create_index(
        &self,
        name: &str,
        collection: &str,
        index_type: IndexType,
        field_path: &str,
    ) -> Result<(), String> {
        let key = format!("{}:{}", collection, name);
        if self.indexes.contains_key(&key) {
            return Err(format!("index {} already exists on {}", name, collection));
        }

        let index: Arc<dyn SecondaryIndex> = match index_type {
            IndexType::Hash => Arc::new(HashIndex::new(name.to_string(), field_path.to_string())),
            IndexType::BTree => Arc::new(BTreeIndex::new(name.to_string(), field_path.to_string())),
            IndexType::FullText => {
                Arc::new(FullTextIndex::new(name.to_string(), field_path.to_string()))
            }
        };

        self.indexes.insert(key.clone(), index);
        // Maintain reverse index for O(1) field lookups
        let field_key = format!("{}:{}", collection, field_path);
        self.field_index.insert(field_key, key);
        Ok(())
    }

    /// Drop an index. Returns an error if the index doesn't exist.
    pub fn drop_index(&self, name: &str, collection: &str) -> Result<(), String> {
        let key = format!("{}:{}", collection, name);
        if let Some((_, idx)) = self.indexes.remove(&key) {
            // Remove from reverse index
            let field_key = format!("{}:{}", collection, idx.field_path());
            self.field_index.remove(&field_key);
            Ok(())
        } else {
            Err(format!("index {} not found on {}", name, collection))
        }
    }

    /// Get an index by name and collection.
    pub fn get(&self, name: &str, collection: &str) -> Option<Arc<dyn SecondaryIndex>> {
        let key = format!("{}:{}", collection, name);
        self.indexes.get(&key).map(|r| r.value().clone())
    }

    /// Find an index on a collection that covers a given field path.
    /// Uses a reverse index for O(1) lookup instead of scanning all entries.
    pub fn find_by_field(
        &self,
        collection: &str,
        field_path: &str,
    ) -> Option<Arc<dyn SecondaryIndex>> {
        let field_key = format!("{}:{}", collection, field_path);
        let index_key = self.field_index.get(&field_key)?;
        self.indexes
            .get(index_key.value())
            .map(|r| r.value().clone())
    }

    /// List all indexes for a collection.
    pub fn list_indexes(&self, collection: &str) -> Vec<Arc<dyn SecondaryIndex>> {
        let prefix = format!("{}:", collection);
        self.indexes
            .iter()
            .filter(|e| e.key().starts_with(&prefix))
            .map(|e| e.value().clone())
            .collect()
    }

    /// List all indexes across all collections, returning `(collection, Index)`.
    pub fn list_all_indexes(&self) -> Vec<(String, Arc<dyn SecondaryIndex>)> {
        self.indexes
            .iter()
            .map(|e| {
                // key is "collection:index_name"
                let key = e.key();
                let collection = match key.find(':') {
                    Some(idx) => key[0..idx].to_string(),
                    None => "".to_string(), // Fallback, shouldn't happen with our format
                };
                (collection, e.value().clone())
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_create_and_get() {
        let reg = IndexRegistry::new();
        reg.create_index("idx_age", "users", IndexType::BTree, "$.age")
            .unwrap();
        assert!(reg.get("idx_age", "users").is_some());
        assert!(reg.get("idx_age", "posts").is_none());
    }

    #[test]
    fn test_drop_index() {
        let reg = IndexRegistry::new();
        reg.create_index("idx_age", "users", IndexType::Hash, "$.age")
            .unwrap();
        reg.drop_index("idx_age", "users").unwrap();
        assert!(reg.get("idx_age", "users").is_none());
    }

    #[test]
    fn test_find_by_field() {
        let reg = IndexRegistry::new();
        reg.create_index("idx_age", "users", IndexType::BTree, "$.age")
            .unwrap();
        let idx = reg.find_by_field("users", "$.age");
        assert!(idx.is_some());
        assert_eq!(idx.unwrap().name(), "idx_age");
    }

    #[test]
    fn test_duplicate_create_fails() {
        let reg = IndexRegistry::new();
        reg.create_index("idx_age", "users", IndexType::Hash, "$.age")
            .unwrap();
        let err = reg.create_index("idx_age", "users", IndexType::Hash, "$.age");
        assert!(err.is_err());
    }
}
