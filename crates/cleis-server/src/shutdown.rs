//! Graceful shutdown: WAL flush, snapshot, and cold storage drain.

use cleis_engine::Engine;
use std::sync::Arc;

/// Flush all in-flight data to durable storage on shutdown.
///
/// 1. Triggers a WAL flush and snapshot of all shards.
/// 2. If tiered cold storage is enabled, writes every live (non-tombstone)
///    key to sled so the dataset survives a restart without WAL replay.
pub fn flush_on_shutdown(engine: &Arc<Engine>, disk_tier: &Option<Arc<cleis_storage::DiskTier>>) {
    engine.snapshot_all();
    engine.flush_wal();

    if let Some(dt) = disk_tier {
        let mut flushed = 0u64;
        for handle in &engine.shards {
            for entry in handle.data.iter() {
                let key = entry.key();
                let chain = entry.value();
                let head = chain.head();
                // Only flush live (non-tombstone) keys
                if let Some(ref value) = head.value {
                    let key_bytes = key.routing_key();
                    let value_bytes: Vec<u8> = match value.as_ref() {
                        cleis_core::Value::Bytes(b) => b.to_vec(),
                        other => rmp_serde::to_vec(other).unwrap_or_default(),
                    };
                    let expires_at_ms = head.expires_at.map(|ts| ts.wall_ms()).unwrap_or(0);
                    if let Err(e) = dt.put(&key_bytes, &value_bytes, expires_at_ms) {
                        tracing::warn!(key = %key, error = %e, "shutdown flush failed");
                    } else {
                        flushed += 1;
                    }
                }
            }
        }
        // Ensure sled has flushed all writes to disk
        if let Err(e) = dt.flush() {
            tracing::warn!(error = %e, "sled flush on shutdown failed");
        }
        tracing::info!(
            "Shutdown flush complete: {} keys written to cold storage",
            flushed
        );
    }
}
