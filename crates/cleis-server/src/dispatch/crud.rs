use super::*;
use bytes::Bytes;
use cleis_cluster::{SwarmController, SwarmTier};
use cleis_codec::{Frame, FrameFlags, ResponseCode};
use cleis_core::{HLCTimestamp, Key, Value};
use cleis_engine::Engine;
use std::sync::Arc;
use tracing::{debug, trace, warn};

/// Notify the LiveQueryRegistry of a write event.
///
/// Extracts the collection name from the key namespace (prefix before `:`).
pub(super) fn notify_live_query(
    ctx: &DispatchContext,
    key: &Key,
    value: Option<Arc<Value>>,
    commit_ts: u64,
) {
    if ctx.live_query.is_empty() {
        return; // Fast path: skip if no active subscriptions
    }
    let key_str = key.to_string();
    let collection = key_str.split(':').next().unwrap_or(&key_str).to_string();
    let event = crate::live_query::WriteEvent {
        collection,
        key: key.clone(),
        value,
        commit_ts,
    };
    let registry = ctx.live_query.clone();
    // Fire-and-forget on a background task to avoid blocking the write path
    tokio::spawn(async move {
        registry.notify_write(event).await;
    });
}

// ===== Basic operation handlers =====

pub(super) fn dispatch_ping(corr_id: u64) -> Frame {
    Frame {
        correlation_id: corr_id,
        flags: FrameFlags::empty(),
        code: ResponseCode::Ok.code(),
        txn_id: None,
        payload: PONG_PAYLOAD.clone(),
    }
}

pub(super) fn dispatch_get(
    engine: &Engine,
    corr_id: u64,
    payload: &[u8],
    ctx: &DispatchContext,
) -> Frame {
    let req: GetRequest = match decode_payload(payload) {
        Ok(r) => r,
        Err(f) => return f,
    };
    if let Some(err) = validate_key_nonempty(&req.key, corr_id) {
        return err;
    }
    if let Some(err) = validate_key_size(engine, &req.key, corr_id) {
        return err;
    }
    let key = Key::parse(&req.key);
    let read_ts = HLCTimestamp::now(&engine.clock);
    let shard = engine.route(&key);
    let has_key = shard.data.contains_key(&key);
    trace!(corr_id, key = %req.key, shard_id = shard.id.0, data_len = shard.data.len(), has_key, read_ts = %read_ts, "dispatch_get lookup");
    match shard.fast_get(&key, read_ts) {
        Ok(Some(value)) => {
            trace!(corr_id, key = %req.key, "dispatch_get found");
            let raw = value_to_raw_bytes(&value);
            Frame {
                correlation_id: corr_id,
                flags: FrameFlags::empty(),
                code: ResponseCode::Ok.code(),
                txn_id: None,
                payload: Bytes::from(raw),
            }
        }
        Ok(None) => {
            // Diagnostic: if key exists but fast_get returns None, dump chain head
            if has_key && let Some(chain_ref) = shard.data.get(&key) {
                let head = chain_ref.head();
                warn!(
                    corr_id,
                    key = %req.key,
                    head_commit_ts = %head.commit_ts,
                    read_ts = %read_ts,
                    has_value = head.value.is_some(),
                    has_expires = head.expires_at.is_some(),
                    "BUG: key exists in shard but visible_at returned None"
                );
            }
            // Check disk tier for cold data before returning NotFound
            if let Some(ref disk_tier) = ctx.disk_tier {
                match disk_tier.get(req.key.as_bytes()) {
                    Ok(Some(cold_value)) => {
                        trace!(corr_id, key = %req.key, "dispatch_get found in cold storage");
                        return Frame {
                            correlation_id: corr_id,
                            flags: FrameFlags::empty(),
                            code: ResponseCode::Ok.code(),
                            txn_id: None,
                            payload: Bytes::from(cold_value),
                        };
                    }
                    Ok(None) => {} // Not in cold storage either
                    Err(e) => {
                        warn!(corr_id, key = %req.key, error = %e, "cold storage read failed");
                    }
                }
            }
            trace!(corr_id, key = %req.key, "dispatch_get NOT FOUND");
            Frame::empty_response(corr_id, ResponseCode::NotFound.code())
        }
        Err(e) => make_error_response(corr_id, ResponseCode::InternalError, &e.to_string()),
    }
}

/// Replicate a write operation based on per-request flags and server config.
///
/// **Per-request control via `SYNC_ACK` flag:**
/// - Flag set → `strict_write` (wait for quorum ack before responding)
/// - Flag not set → `async_write` via `tokio::spawn` (fire-and-forget)
///
/// The server's configured `sync_tier()` acts as the default when no flag is set.
/// Clients can always escalate to synchronous by setting the flag.
#[allow(clippy::too_many_arguments)] // Replication needs key, value, timestamps, TTL, flags, and swarm ref; these are independent parameters from different call sites
pub(super) async fn replicate_write(
    swarm: &Option<Arc<SwarmController>>,
    corr_id: u64,
    flags: FrameFlags,
    key: String,
    value: Option<Vec<u8>>,
    ts: u64,
    ttl_seconds: Option<u64>,
    is_delete: bool,
) -> Option<Frame> {
    let sc = match swarm {
        Some(sc) => sc,
        None => return None,
    };

    // Per-request SYNC_ACK flag overrides the server default.
    // If flag is set, always wait for quorum. If not, check server tier.
    let want_sync = flags.contains(FrameFlags::SYNC_ACK)
        || matches!(sc.sync_tier(), SwarmTier::Strict | SwarmTier::Acid);

    debug!(
        corr_id,
        sync_ack = flags.contains(FrameFlags::SYNC_ACK),
        server_tier = ?sc.sync_tier(),
        want_sync,
        is_delete,
        "replicate_write start"
    );
    let t0 = std::time::Instant::now();

    if !want_sync {
        // Fire-and-forget — don't block the client response
        let sc = Arc::clone(sc);
        tokio::spawn(async move {
            sc.async_write(key, value, ts, ttl_seconds, is_delete).await;
        });
        trace!(
            corr_id,
            elapsed_us = t0.elapsed().as_micros() as u64,
            "replicate_write async spawned"
        );
        return None;
    }

    // Synchronous: await quorum confirmation before returning to client
    let result = sc
        .strict_write(key, value, ts, ttl_seconds, is_delete)
        .await;
    let elapsed = t0.elapsed();
    match result {
        cleis_cluster::SwarmResult::Ok => {
            debug!(
                corr_id,
                elapsed_us = elapsed.as_micros() as u64,
                "replicate_write quorum ok"
            );
            None
        }
        cleis_cluster::SwarmResult::Unavailable {
            reachable,
            required,
        } => {
            warn!(
                corr_id,
                reachable,
                required,
                elapsed_us = elapsed.as_micros() as u64,
                "replicate_write quorum not met"
            );
            Some(make_error_response(
                corr_id,
                ResponseCode::ServerBusy,
                &format!(
                    "replication quorum not met: {}/{} peers",
                    reachable, required
                ),
            ))
        }
        cleis_cluster::SwarmResult::Conflict { conflict_ts } => {
            warn!(
                corr_id,
                conflict_ts,
                elapsed_us = elapsed.as_micros() as u64,
                "replicate_write conflict"
            );
            Some(make_error_response(
                corr_id,
                ResponseCode::TxnConflict,
                &format!("replication conflict at ts={}", conflict_ts),
            ))
        }
        cleis_cluster::SwarmResult::Error(e) => {
            warn!(corr_id, error = %e, elapsed_us = elapsed.as_micros() as u64,
                "replicate_write error");
            Some(make_error_response(
                corr_id,
                ResponseCode::InternalError,
                &format!("replication error: {}", e),
            ))
        }
    }
}

pub(super) async fn dispatch_set(
    engine: &Engine,
    corr_id: u64,
    payload: &[u8],
    flags: FrameFlags,
    swarm: Option<Arc<SwarmController>>,
    ctx: &DispatchContext,
) -> Frame {
    let req: SetRequest = match decode_payload(payload) {
        Ok(r) => r,
        Err(f) => return f,
    };
    if let Some(err) = validate_key_nonempty(&req.key, corr_id) {
        return err;
    }
    if let Some(err) = validate_key_size(engine, &req.key, corr_id) {
        return err;
    }
    if let Some(err) = validate_value_size(engine, &req.value, corr_id) {
        return err;
    }
    // Estimate memory cost: value size + per-version overhead (Arc, ArcSwap, etc.)
    let estimated_bytes = req.value.len() as u64 + 128;
    if let Some(err) = check_memory_pressure(engine, corr_id, estimated_bytes).await {
        return err;
    }
    let key_str = req.key.clone();
    let raw_value = req.value.clone();
    let key = Key::parse(&req.key);
    let shard_id = engine.route(&key).id.0;
    trace!(corr_id, key = %key_str, val_len = raw_value.len(), shard_id, "dispatch_set");
    let value: Value = match rmp_serde::from_slice(&req.value) {
        Ok(v) => v,
        Err(_) => Value::Bytes(Bytes::from(req.value)),
    };
    let ttl_seconds = sanitize_ttl(req.ttl_seconds, engine.default_ttl_seconds);

    // If if_not_exists is set, check whether the key already exists
    if req.if_not_exists {
        let read_ts = HLCTimestamp::now(&engine.clock);
        match engine.route(&key).exists(key.clone(), read_ts).await {
            Ok(true) => {
                // Key already exists — return ALREADY_EXISTS to signal NX failure
                return Frame::empty_response(corr_id, ResponseCode::AlreadyExists.code());
            }
            Ok(false) => { /* proceed with the write */ }
            Err(e) => {
                return make_error_response(corr_id, ResponseCode::InternalError, &e.to_string());
            }
        }
    }

    // Inline fast path: bypass channel entirely (best for single/low-core)
    if engine.inline_writes && ttl_seconds.is_none() {
        let shard = engine.route(&key);
        let shard_id = shard.id;
        return match shard.fast_set(key.clone(), Arc::new(value.clone())) {
            Ok(()) => {
                // WAL append
                let ts_now = HLCTimestamp::now(&engine.clock);
                engine.append_wal(shard_id, &key, Some(&value), ts_now, None);
                // Write-through to disk tier
                if let Some(ref dt) = ctx.disk_tier
                    && let Err(e) = dt.put(key_str.as_bytes(), &raw_value, 0)
                {
                    warn!(corr_id, key = %key_str, error = %e, "disk tier write-through failed");
                }
                let ts = HLCTimestamp::now(&engine.clock).as_u64();
                if let Some(err) = replicate_write(
                    &swarm,
                    corr_id,
                    flags,
                    key_str,
                    Some(raw_value),
                    ts,
                    None,
                    false,
                )
                .await
                {
                    return err;
                }
                // Notify LiveQuery subscribers
                notify_live_query(ctx, &key, Some(Arc::new(value)), ts);
                Frame {
                    correlation_id: corr_id,
                    flags: FrameFlags::empty(),
                    code: ResponseCode::Ok.code(),
                    txn_id: None,
                    payload: OK_PAYLOAD.clone(),
                }
            }
            Err(e) => make_error_response(corr_id, ResponseCode::InternalError, &e.to_string()),
        };
    }

    // Channel path: shard task processes the write (best for multi-core)
    let ttl = ttl_seconds.map(cleis_core::TtlPolicy::with_ttl_seconds);
    let shard = engine.route(&key);
    let shard_id = shard.id;
    match shard.set(key.clone(), Arc::new(value.clone()), ttl).await {
        Ok(()) => {
            // WAL append
            let ts_now = HLCTimestamp::now(&engine.clock);
            let expires_at = ttl_seconds.map(|s| {
                let ms = std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_millis() as u64
                    + s * 1000;
                HLCTimestamp::from_u64(ms)
            });
            engine.append_wal(shard_id, &key, Some(&value), ts_now, expires_at);
            // Write-through to disk tier
            if let Some(ref dt) = ctx.disk_tier {
                let expires_at_ms = ttl_seconds
                    .map(|s| {
                        std::time::SystemTime::now()
                            .duration_since(std::time::UNIX_EPOCH)
                            .unwrap_or_default()
                            .as_millis() as u64
                            + s * 1000
                    })
                    .unwrap_or(0);
                if let Err(e) = dt.put(key_str.as_bytes(), &raw_value, expires_at_ms) {
                    warn!(corr_id, key = %key_str, error = %e, "disk tier write-through failed");
                }
            }
            let ts = HLCTimestamp::now(&engine.clock).as_u64();
            if let Some(err) = replicate_write(
                &swarm,
                corr_id,
                flags,
                key_str,
                Some(raw_value),
                ts,
                ttl_seconds,
                false,
            )
            .await
            {
                return err;
            }
            // Notify LiveQuery subscribers
            notify_live_query(ctx, &key, Some(Arc::new(value)), ts);
            Frame {
                correlation_id: corr_id,
                flags: FrameFlags::empty(),
                code: ResponseCode::Ok.code(),
                txn_id: None,
                payload: OK_PAYLOAD.clone(),
            }
        }
        Err(e) => make_error_response(corr_id, ResponseCode::InternalError, &e.to_string()),
    }
}

pub(super) async fn dispatch_delete(
    engine: &Engine,
    corr_id: u64,
    payload: &[u8],
    flags: FrameFlags,
    swarm: Option<Arc<SwarmController>>,
    ctx: &DispatchContext,
) -> Frame {
    let req: DeleteRequest = match decode_payload(payload) {
        Ok(r) => r,
        Err(f) => return f,
    };
    if let Some(err) = validate_key_nonempty(&req.key, corr_id) {
        return err;
    }
    if let Some(err) = validate_key_size(engine, &req.key, corr_id) {
        return err;
    }
    let key_str = req.key.clone();
    let key = Key::parse(&req.key);
    let shard = engine.route(&key);
    let shard_id = shard.id;
    match shard.delete(key.clone()).await {
        Ok(deleted) => {
            if deleted {
                // WAL append (tombstone)
                let ts_now = HLCTimestamp::now(&engine.clock);
                engine.append_wal(shard_id, &key, None, ts_now, None);
                // Delete from disk tier too
                if let Some(ref dt) = ctx.disk_tier {
                    let _ = dt.delete(key_str.as_bytes());
                }
                let ts = HLCTimestamp::now(&engine.clock).as_u64();
                if let Some(err) =
                    replicate_write(&swarm, corr_id, flags, key_str, None, ts, None, true).await
                {
                    return err;
                }
                // Notify LiveQuery subscribers (tombstone)
                notify_live_query(ctx, &key, None, ts);
            }
            let resp = DeleteResponse { deleted };
            Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
        }
        Err(e) => make_error_response(corr_id, ResponseCode::InternalError, &e.to_string()),
    }
}

pub(super) async fn dispatch_exists(engine: &Engine, corr_id: u64, payload: &[u8]) -> Frame {
    let req: ExistsRequest = match decode_payload(payload) {
        Ok(r) => r,
        Err(f) => return f,
    };
    if let Some(err) = validate_key_nonempty(&req.key, corr_id) {
        return err;
    }
    if let Some(err) = validate_key_size(engine, &req.key, corr_id) {
        return err;
    }
    let key = Key::parse(&req.key);
    let read_ts = HLCTimestamp::now(&engine.clock);
    match engine.route(&key).exists(key, read_ts).await {
        Ok(exists) => {
            let resp = ExistsResponse { exists };
            Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
        }
        Err(e) => make_error_response(corr_id, ResponseCode::InternalError, &e.to_string()),
    }
}
