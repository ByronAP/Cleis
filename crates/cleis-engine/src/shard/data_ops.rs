use super::*;
use cleis_core::timestamp::HLCTimestamp;
use cleis_core::{CleisError, Key, TxnId, Value};
use cleis_mvcc::{Version, VersionChain};
use std::sync::Arc;
use std::sync::atomic::Ordering;

use crate::field_extract::extract_field;

impl Shard {
    // ===== Non-transactional data operations =====

    pub(super) fn handle_get(
        &mut self,
        key: &Key,
        read_ts: HLCTimestamp,
    ) -> Result<Option<Arc<Value>>, CleisError> {
        self.stats.gets.fetch_add(1, Ordering::Relaxed);
        self.touch_access(key);
        match self.data.get(key) {
            Some(chain) => {
                let version = chain.visible_at(read_ts);
                // Sliding TTL: refresh idle_timeout on read
                if let Some(v) = &version
                    && let Some(exp) = v.expires_at
                {
                    // Re-schedule TTL if the key was accessed
                    self.ttl_wheel.schedule(key.clone(), exp);
                }
                Ok(version.and_then(|v| v.value.clone()))
            }
            None => Ok(None),
        }
    }

    pub(super) fn handle_set(
        &mut self,
        key: Key,
        value: Arc<Value>,
        ttl: Option<cleis_core::TtlPolicy>,
    ) -> Result<(), CleisError> {
        self.stats.sets.fetch_add(1, Ordering::Relaxed);
        let ts = HLCTimestamp::now(&self.clock);
        let expires_at = ttl.as_ref().and_then(|t| t.expires_at);

        // Compute memory delta before moving value
        // P2-6 requirement included here: Arc + ArcSwap overhead ~80 bytes
        const VERSION_OVERHEAD: usize = 80;
        let mem_delta = std::mem::size_of::<Version>() + VERSION_OVERHEAD + value.approx_size();

        // Keep a reference for index updates (Arc clone is cheap)
        let value_for_index = value.clone();

        // If updating an existing key, remove old index entries first
        let collection = std::str::from_utf8(&key.namespace).unwrap_or("default");
        if let Some(chain) = self.data.get(&key) {
            let old_head = chain.head();
            if let Some(ref old_val) = old_head.value {
                for idx in self.index_registry.list_indexes(collection) {
                    if let Some(field_val) = extract_field(old_val, idx.field_path()) {
                        idx.remove(&key, field_val);
                    }
                }
            }
        }

        match self.data.get(&key) {
            Some(chain) => {
                let old_head = chain.head();
                let old_size = std::mem::size_of::<Version>() + 80
                    + old_head.value.as_ref().map_or(0, |v| v.approx_size());
                let version = Arc::new(Version {
                    commit_ts: ts,
                    written_by: TxnId::new(0),
                    value: Some(value),
                    expires_at,
                    prev: None, // Drop old chain immediately — no snapshot reads for non-txn writes
                });
                chain.prepend(version);
                // Net memory: dispatch reserved mem_delta, but we freed the old version
                if mem_delta as u64 > old_size as u64 {
                    self.stats
                        .memory_bytes
                        .fetch_add((mem_delta - old_size) as u64, Ordering::Relaxed);
                } else {
                    self.stats
                        .memory_bytes
                        .fetch_sub((old_size - mem_delta) as u64, Ordering::Relaxed);
                }
                self.memory_mgr.track_free(old_size as u64);
            }
            None => {
                let version = Arc::new(Version {
                    commit_ts: ts,
                    written_by: TxnId::new(0),
                    value: Some(value),
                    expires_at,
                    prev: None,
                });
                self.data
                    .insert(key.clone(), Arc::new(VersionChain::new(version)));
                self.stats.key_count.fetch_add(1, Ordering::Relaxed);
                self.stats
                    .memory_bytes
                    .fetch_add(mem_delta as u64, Ordering::Relaxed);
            }
        }

        // Register TTL if present
        if let Some(exp) = expires_at {
            self.ttl_wheel.schedule(key.clone(), exp);
        }
        self.touch_access(&key);

        // Insert new index entries
        for idx in self.index_registry.list_indexes(collection) {
            if let Some(field_val) = extract_field(&value_for_index, idx.field_path()) {
                idx.insert(&key, field_val);
            }
        }

        Ok(())
    }

    pub(super) fn handle_delete(&mut self, key: Key) -> Result<bool, CleisError> {
        self.stats.deletes.fetch_add(1, Ordering::Relaxed);
        let ts = HLCTimestamp::now(&self.clock);

        match self.data.get(&key) {
            Some(chain) => {
                let current_head = chain.head();
                if current_head.value.is_none() {
                    // Already a tombstone
                    return Ok(false);
                }
                // Remove from secondary indexes before tombstoning
                if let Some(ref old_val) = current_head.value {
                    let collection = std::str::from_utf8(&key.namespace).unwrap_or("default");
                    for idx in self.index_registry.list_indexes(collection) {
                        if let Some(field_val) = extract_field(old_val, idx.field_path()) {
                            idx.remove(&key, field_val);
                        }
                    }
                }
                let tombstone = Arc::new(Version {
                    commit_ts: ts,
                    written_by: TxnId::new(0),
                    value: None,
                    expires_at: None,
                    prev: Some(current_head),
                });
                chain.prepend(tombstone);
                Ok(true)
            }
            None => Ok(false),
        }
    }

    pub(super) fn handle_exists(&self, key: &Key, read_ts: HLCTimestamp) -> bool {
        self.data
            .get(key)
            .and_then(|chain| chain.visible_at(read_ts))
            .is_some()
    }

    // ===== Eviction support =====

    /// Record an access for LRU/LFU tracking.
    pub(super) fn touch_access(&self, key: &Key) {
        let now_ms = cleis_core::timestamp::system_time_ms();
        self.last_access.insert(key.clone(), now_ms);
        self.access_count
            .entry(key.clone())
            .and_modify(|c| *c += 1)
            .or_insert(1);
    }

    /// Random-sample keys for eviction candidate selection.
    pub(super) fn sample_keys(&self, count: usize) -> Vec<(Key, u64)> {
        // Sample up to `count` keys with their last_access timestamp
        self.last_access
            .iter()
            .take(count)
            .map(|entry| (entry.key().clone(), *entry.value()))
            .collect()
    }

    /// Evict specific keys and return bytes freed.
    ///
    /// If an `on_evict` callback is registered, writes each key's data to cold
    /// storage before removing from memory, ensuring no data is lost.
    pub(super) fn evict_keys(&mut self, keys: &[Key]) -> u64 {
        let mut freed = 0u64;
        for key in keys {
            if let Some((_k, chain)) = self.data.remove(key) {
                let head = chain.head();

                // Write to cold storage BEFORE freeing memory
                if let Some(ref on_evict) = self.on_evict {
                    if let Some(ref val) = head.value {
                        let key_bytes = key.to_string().into_bytes();
                        let value_bytes = match val.as_ref() {
                            Value::Bytes(b) => b.to_vec(),
                            // For non-Bytes types, store debug repr as bytes.
                            // These are extremely rare in practice.
                            other => format!("{:?}", other).into_bytes(),
                        };
                        // Extract TTL expiry if present
                        let expires_at_ms = head
                            .expires_at
                            .as_ref()
                            .map(|ts| ts.as_u64())
                            .unwrap_or(0);
                        on_evict(&key_bytes, &value_bytes, expires_at_ms);
                    }
                }

                if let Some(ref val) = head.value {
                    freed += val.approx_size() as u64;
                }
                const VERSION_OVERHEAD: u64 = 80;
                freed += std::mem::size_of::<Version>() as u64 + VERSION_OVERHEAD;
                self.stats.key_count.fetch_sub(1, Ordering::Relaxed);
                self.last_access.remove(key);
                self.access_count.remove(key);
            }
        }
        self.stats.memory_bytes.fetch_sub(freed, Ordering::Relaxed);
        self.memory_mgr.track_free(freed);
        freed
    }

    // ===== Scan support =====

    /// Scan all keys in this shard matching a prefix.
    ///
    /// Returns (Key, Value) pairs for the visible version at read_ts.
    pub(super) fn scan_prefix(&self, prefix: &str, read_ts: HLCTimestamp) -> Vec<(Key, Value)> {
        let mut results = Vec::new();
        for entry in self.data.iter() {
            let key = entry.key();
            let chain = entry.value();
            if key.to_string().starts_with(prefix)
                && let Some(version) = chain.visible_at(read_ts)
                && let Some(ref value) = version.value
            {
                results.push((key.clone(), (**value).clone()));
            }
        }
        results
    }

    // ===== Swarm sync =====

    /// Write a version at a specific HLC timestamp (for remote writes).
    ///
    /// This is used by the SwarmController to apply writes received from peer
    /// nodes at the exact timestamp they were committed on the originating node.
    pub(super) fn handle_set_at(
        &mut self,
        key: Key,
        value: Arc<Value>,
        commit_ts: HLCTimestamp,
        ttl: Option<cleis_core::TtlPolicy>,
    ) -> Result<(), CleisError> {
        self.stats.sets.fetch_add(1, Ordering::Relaxed);
        let expires_at = ttl.as_ref().and_then(|t| t.expires_at);
        const VERSION_OVERHEAD: usize = 80;
        let mem_delta = std::mem::size_of::<Version>() + VERSION_OVERHEAD + value.approx_size();

        let value_for_index = value.clone();
        let collection = std::str::from_utf8(&key.namespace).unwrap_or("default");
        let mut applied = false;

        match self.data.get(&key) {
            Some(chain) => {
                let current_head = chain.head();
                // Only apply if this version is newer than what we have
                if commit_ts > current_head.commit_ts {
                    // Remove old index entries before update
                    if let Some(ref old_val) = current_head.value {
                        for idx in self.index_registry.list_indexes(collection) {
                            if let Some(field_val) = extract_field(old_val, idx.field_path()) {
                                idx.remove(&key, field_val);
                            }
                        }
                    }
                    let version = Arc::new(Version {
                        commit_ts,
                        written_by: TxnId::new(0),
                        value: Some(value),
                        expires_at,
                        prev: Some(current_head),
                    });
                    chain.prepend(version);
                    applied = true;
                }
                // else: silently ignore older versions (LWW convergence)
            }
            None => {
                let version = Arc::new(Version {
                    commit_ts,
                    written_by: TxnId::new(0),
                    value: Some(value),
                    expires_at,
                    prev: None,
                });
                self.data
                    .insert(key.clone(), Arc::new(VersionChain::new(version)));
                self.stats.key_count.fetch_add(1, Ordering::Relaxed);
                applied = true;
            }
        }

        if let Some(exp) = expires_at {
            self.ttl_wheel.schedule(key.clone(), exp);
        }
        self.stats
            .memory_bytes
            .fetch_add(mem_delta as u64, Ordering::Relaxed);
        self.touch_access(&key);

        // Insert new index entries only if write was applied
        if applied {
            for idx in self.index_registry.list_indexes(collection) {
                if let Some(field_val) = extract_field(&value_for_index, idx.field_path()) {
                    idx.insert(&key, field_val);
                }
            }
        }

        Ok(())
    }

    /// Dump all key-value pairs with their commit timestamps (for bootstrap snapshot).
    pub(super) fn handle_snapshot(&self) -> Vec<(Key, Value, HLCTimestamp)> {
        let mut entries = Vec::new();
        for entry in self.data.iter() {
            let key = entry.key();
            let chain = entry.value();
            let head = chain.head();
            if let Some(ref value) = head.value {
                entries.push((key.clone(), (**value).clone(), head.commit_ts));
            }
        }
        entries
    }

    // ===== Chain access helpers =====

    /// Get a reference to a version chain (used by TransactionManager during commit).
    pub fn get_chain(&self, key: &Key) -> Option<Arc<VersionChain>> {
        self.data.get(key).map(|r| r.value().clone())
    }

    /// Get or create a version chain (used by TransactionManager during commit).
    pub fn ensure_chain(&mut self, key: &Key) -> Arc<VersionChain> {
        self.data
            .entry(key.clone())
            .or_insert_with(|| {
                self.stats.key_count.fetch_add(1, Ordering::Relaxed);
                Arc::new(VersionChain::new(Arc::new(Version {
                    commit_ts: HLCTimestamp::ZERO,
                    written_by: TxnId::new(0),
                    value: None,
                    expires_at: None,
                    prev: None,
                })))
            })
            .clone()
    }

    /// Return a reference to the shared data map (for ShardHandle fast reads).
    pub fn shared_data(&self) -> ShardData {
        self.data.clone()
    }
}
