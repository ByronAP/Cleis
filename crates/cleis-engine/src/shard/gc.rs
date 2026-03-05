use super::*;
use cleis_core::TxnId;
use cleis_core::timestamp::HLCTimestamp;
use cleis_mvcc::Version;
use std::sync::Arc;
use std::sync::atomic::Ordering;

impl Shard {
    pub(super) fn prune_version_chain(&mut self, key: &cleis_core::Key, horizon: HLCTimestamp) {
        if let Some(chain) = self.data.get(key) {
            let pruned = chain.prune(horizon);
            self.stats
                .gc_pruned
                .fetch_add(pruned as u64, Ordering::Relaxed);

            // If the chain is dead (tombstone below horizon), remove the key
            if chain.is_dead(horizon) {
                drop(chain); // Release DashMap read lock before removing
                self.data.remove(key);
                self.last_access.remove(key);
                self.access_count.remove(key);
                self.stats.key_count.fetch_sub(1, Ordering::Relaxed);
            }
        }
    }

    pub(super) fn handle_ttl_tick(&mut self) {
        let expired_keys = self.ttl_wheel.tick();
        let ts = HLCTimestamp::now(&self.clock);

        for key in expired_keys {
            // Verify the key is actually expired (TTL may have been refreshed)
            if let Some(chain) = self.data.get(&key) {
                let head = chain.head();
                if let Some(exp) = head.expires_at
                    && exp.wall_ms() <= cleis_core::timestamp::system_time_ms()
                {
                    // Actually expired — create tombstone
                    let tombstone = Arc::new(Version {
                        commit_ts: ts,
                        written_by: TxnId::new(0),
                        value: None,
                        expires_at: None,
                        prev: Some(head),
                    });
                    chain.prepend(tombstone);
                    self.stats.deletes.fetch_add(1, Ordering::Relaxed);
                    // Notify LiveQuery subscribers of TTL-based deletion
                    if let Some(ref on_ttl_delete) = self.on_ttl_delete {
                        on_ttl_delete(&key, ts);
                    }
                    // Delete expired key from cold storage
                    if let Some(ref on_expire) = self.on_expire {
                        let key_bytes = key.routing_key();
                        on_expire(&key_bytes);
                    }
                }
            }
        }
    }
}
