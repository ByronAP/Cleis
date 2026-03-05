use super::*;
use crate::Session;
use crate::dispatch::crud::replicate_write;
use bytes::Bytes;
use cleis_cluster::SwarmController;
use cleis_codec::{Command, Frame, FrameFlags, ResponseCode};
use cleis_core::{HLCTimestamp, Key, Value};
use cleis_engine::Engine;
use std::sync::Arc;
use tracing::warn;

// ===== Batch operation handlers =====

pub(super) async fn dispatch_mget(
    engine: &Engine,
    corr_id: u64,
    payload: &[u8],
    session: &Session,
    ctx: &DispatchContext,
) -> Frame {
    let req: MGetRequest = match decode_payload(payload) {
        Ok(r) => r,
        Err(f) => return f,
    };
    if req.keys.is_empty() {
        warn!(
            corr_id,
            "invalid param received from client: MGET with empty keys array"
        );
        return make_error_response(
            corr_id,
            ResponseCode::BadRequest,
            "MGET requires at least one key",
        );
    }
    if req.keys.len() > MAX_MGET_KEYS {
        warn!(
            corr_id,
            count = req.keys.len(),
            max = MAX_MGET_KEYS,
            "invalid param received from client: MGET key count exceeds limit"
        );
        return make_error_response(
            corr_id,
            ResponseCode::BadRequest,
            &format!(
                "MGET too many keys: {} (max: {})",
                req.keys.len(),
                MAX_MGET_KEYS
            ),
        );
    }
    // Per-key ACL check
    if ctx.acl.is_enabled()
        && let Some(ref username) = session.authenticated_user
    {
        for key_str in &req.keys {
            if !ctx.acl.authorize(username, &Command::Get, Some(key_str)) {
                return make_error_response(
                    corr_id,
                    ResponseCode::PermissionDenied,
                    &format!("access denied for key '{}'", key_str),
                );
            }
        }
    }
    let read_ts = HLCTimestamp::now(&engine.clock);
    let mut values: Vec<(bool, Option<Vec<u8>>)> = Vec::with_capacity(req.keys.len());

    for key_str in &req.keys {
        let key = Key::parse(key_str);
        match engine.route(&key).get(key, read_ts).await {
            Ok(Some(val)) => {
                let raw = value_to_raw_bytes(&val);
                values.push((true, Some(raw)));
            }
            Ok(None) | Err(_) => {
                values.push((false, None));
            }
        }
    }

    // Build MGET response manually to ensure value bytes use msgpack bin format.
    // rmp_serde::to_vec_named encodes Vec<u8> as array of ints; clients like Go require bin format.
    let mut buf = Vec::new();
    rmp::encode::write_map_len(&mut buf, 1).unwrap();
    rmp::encode::write_str(&mut buf, "values").unwrap();
    rmp::encode::write_array_len(&mut buf, values.len() as u32).unwrap();
    for (found, raw_value) in &values {
        if *found {
            let val = raw_value.as_ref().unwrap();
            rmp::encode::write_map_len(&mut buf, 3).unwrap();
            rmp::encode::write_str(&mut buf, "found").unwrap();
            rmp::encode::write_bool(&mut buf, true).unwrap();
            rmp::encode::write_str(&mut buf, "value").unwrap();
            rmp::encode::write_bin(&mut buf, val).unwrap();
            rmp::encode::write_str(&mut buf, "version_ts").unwrap();
            rmp::encode::write_uint(&mut buf, 0).unwrap();
        } else {
            rmp::encode::write_map_len(&mut buf, 2).unwrap();
            rmp::encode::write_str(&mut buf, "found").unwrap();
            rmp::encode::write_bool(&mut buf, false).unwrap();
            rmp::encode::write_str(&mut buf, "version_ts").unwrap();
            rmp::encode::write_uint(&mut buf, 0).unwrap();
        }
    }

    Frame {
        correlation_id: corr_id,
        flags: FrameFlags::empty(),
        code: ResponseCode::Ok.code(),
        txn_id: None,
        payload: Bytes::from(buf),
    }
}

pub(super) async fn dispatch_mset(
    engine: &Engine,
    corr_id: u64,
    payload: &[u8],
    flags: FrameFlags,
    swarm: Option<Arc<SwarmController>>,
    session: &Session,
    ctx: &DispatchContext,
) -> Frame {
    let req: MSetRequest = match decode_payload(payload) {
        Ok(r) => r,
        Err(f) => return f,
    };
    if req.entries.is_empty() {
        warn!(
            corr_id,
            "invalid param received from client: MSET with empty entries array"
        );
        return make_error_response(
            corr_id,
            ResponseCode::BadRequest,
            "MSET requires at least one entry",
        );
    }
    if req.entries.len() > MAX_MSET_ENTRIES {
        warn!(
            corr_id,
            count = req.entries.len(),
            max = MAX_MSET_ENTRIES,
            "invalid param received from client: MSET entry count exceeds limit"
        );
        return make_error_response(
            corr_id,
            ResponseCode::BadRequest,
            &format!(
                "MSET too many entries: {} (max: {})",
                req.entries.len(),
                MAX_MSET_ENTRIES
            ),
        );
    }

    // Per-key ACL check
    if ctx.acl.is_enabled()
        && let Some(ref username) = session.authenticated_user
    {
        for entry in &req.entries {
            if !ctx.acl.authorize(username, &Command::Set, Some(&entry.key)) {
                return make_error_response(
                    corr_id,
                    ResponseCode::PermissionDenied,
                    &format!("access denied for key '{}'", entry.key),
                );
            }
        }
    }

    // Estimate total batch memory cost
    let estimated_bytes: u64 = req.entries.iter().map(|e| e.value.len() as u64 + 128).sum();
    if let Some(err) = check_memory_pressure(engine, corr_id, estimated_bytes).await {
        return err;
    }
    for entry in &req.entries {
        if let Some(err) = validate_key_size(engine, &entry.key, corr_id) {
            return err;
        }
        if let Some(err) = validate_value_size(engine, &entry.value, corr_id) {
            return err;
        }
        let key = Key::parse(&entry.key);
        let value: Value = match rmp_serde::from_slice(&entry.value) {
            Ok(v) => v,
            Err(_) => Value::Bytes(Bytes::from(entry.value.clone())),
        };
        let sanitized_ttl = sanitize_ttl(entry.ttl_seconds, engine.default_ttl_seconds);
        let ttl = sanitized_ttl.map(cleis_core::TtlPolicy::with_ttl_seconds);

        let shard = engine.route(&key);
        let shard_id = shard.id;
        if let Err(e) = shard.set(key.clone(), Arc::new(value.clone()), ttl).await {
            return make_error_response(corr_id, ResponseCode::InternalError, &e.to_string());
        }

        // WAL append
        let ts_now = HLCTimestamp::now(&engine.clock);
        let expires_at = sanitized_ttl.map(|s| {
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
            let expires_at_ms = sanitized_ttl
                .map(|s| {
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .unwrap_or_default()
                        .as_millis() as u64
                        + s * 1000
                })
                .unwrap_or(0);
            if let Err(e) = dt.put(entry.key.as_bytes(), &entry.value, expires_at_ms) {
                warn!(corr_id, key = %entry.key, error = %e, "MSET disk tier write-through failed");
            }
        }

        let ts = HLCTimestamp::now(&engine.clock).as_u64();
        if let Some(err) = replicate_write(
            &swarm,
            corr_id,
            flags,
            entry.key.clone(),
            Some(entry.value.clone()),
            ts,
            sanitized_ttl,
            false,
        )
        .await
        {
            return err;
        }

        // Notify LiveQuery subscribers of each write
        super::crud::notify_live_query(ctx, &key, Some(Arc::new(value)), ts);
    }

    Frame {
        correlation_id: corr_id,
        flags: FrameFlags::empty(),
        code: ResponseCode::Ok.code(),
        txn_id: None,
        payload: OK_PAYLOAD.clone(),
    }
}
