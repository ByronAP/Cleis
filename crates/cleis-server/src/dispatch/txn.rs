use super::*;
use crate::Session;
use bytes::Bytes;
use cleis_codec::{Command, Frame, FrameFlags, ResponseCode};
use cleis_core::{HLCTimestamp, Key, Value};
use cleis_engine::Engine;
use std::sync::Arc;
use tracing::warn;

// ===== Transaction operation handlers =====

/// Minimum reservation for TXN_BEGIN: covers transaction state, read/write
/// set allocations, and correlation tracking overhead.
const TXN_STATE_RESERVATION_BYTES: u64 = 1024;

/// Per-key storage overhead: Arc (8) + ArcSwap (8) + VersionEntry (64)
/// + HashMap bucket (32) + alignment padding (16) = 128 bytes.
const PER_KEY_STORAGE_OVERHEAD: u64 = 128;

pub(super) async fn dispatch_txn_begin(
    engine: &Engine,
    corr_id: u64,
    payload: &[u8],
    session: &mut Session,
) -> Frame {
    if let Some(err) = check_memory_pressure(engine, corr_id, TXN_STATE_RESERVATION_BYTES).await {
        return err;
    }
    if session.active_txn.is_some() {
        return make_error_response(
            corr_id,
            ResponseCode::BadRequest,
            "transaction already active on this connection",
        );
    }
    let req: TxnBeginRequest =
        decode_payload(payload).unwrap_or(TxnBeginRequest { timeout_ms: None });
    // Never trust the client: treat 0 as "use server default", clamp to [1s, 5min].
    const MIN_TXN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);
    const MAX_TXN_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);
    let timeout = req.timeout_ms.filter(|&ms| ms > 0).map(|ms| {
        let dur = std::time::Duration::from_millis(ms);
        let clamped = dur.clamp(MIN_TXN_TIMEOUT, MAX_TXN_TIMEOUT);
        if clamped != dur {
            warn!(
                requested_ms = ms,
                clamped_ms = clamped.as_millis() as u64,
                "invalid param received from client: txn timeout_ms out of range, clamped"
            );
        }
        clamped
    });
    if req.timeout_ms == Some(0) {
        warn!(
            corr_id,
            "invalid param received from client: txn timeout_ms=0 treated as server default"
        );
    }
    let txn_id = engine.txn_mgr.begin(timeout);
    session.active_txn = Some(txn_id);

    let resp = TxnBeginResponse {
        txn_id: txn_id.as_u64(),
    };
    Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
}

pub(super) async fn dispatch_txn_get(
    engine: &Engine,
    corr_id: u64,
    payload: &[u8],
    session: &mut Session,
) -> Frame {
    let txn_id = match session.active_txn {
        Some(id) => id,
        None => {
            return make_error_response(corr_id, ResponseCode::BadRequest, "no active transaction");
        }
    };
    let req: GetRequest = match decode_payload(payload) {
        Ok(r) => r,
        Err(f) => return f,
    };
    let key = Key::parse(&req.key);
    match engine.route(&key).txn_get(txn_id, key).await {
        Ok(Some(value)) => {
            let payload = value_to_raw_bytes(&value);
            Frame {
                correlation_id: corr_id,
                flags: FrameFlags::empty(),
                code: ResponseCode::Ok.code(),
                txn_id: None,
                payload: Bytes::from(payload),
            }
        }
        Ok(None) => Frame::empty_response(corr_id, ResponseCode::NotFound.code()),
        Err(e) => {
            // If the error is a txn error, the transaction may have been aborted
            session.active_txn = None;
            make_error_response(corr_id, ResponseCode::TxnConflict, &e.to_string())
        }
    }
}

pub(super) async fn dispatch_txn_set(
    engine: &Engine,
    corr_id: u64,
    payload: &[u8],
    session: &mut Session,
) -> Frame {
    let txn_id = match session.active_txn {
        Some(id) => id,
        None => {
            return make_error_response(corr_id, ResponseCode::BadRequest, "no active transaction");
        }
    };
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

    // Safety check: ensure the transaction doesn't grow unbounded
    let op_count = engine.txn_mgr.len(txn_id);
    if op_count >= MAX_TXN_OPS {
        warn!(
            corr_id,
            txn_id = txn_id.as_u64(),
            op_count,
            max = MAX_TXN_OPS,
            "transaction write buffer exceeded limit"
        );
        return make_error_response(
            corr_id,
            ResponseCode::BadRequest,
            &format!(
                "transaction write buffer exceeded limit of {} operations",
                MAX_TXN_OPS
            ),
        );
    }

    let estimated_bytes = req.value.len() as u64 + PER_KEY_STORAGE_OVERHEAD;
    if let Some(err) = check_memory_pressure(engine, corr_id, estimated_bytes).await {
        return err;
    }
    let key = Key::parse(&req.key);
    let value: Value = match rmp_serde::from_slice(&req.value) {
        Ok(v) => v,
        Err(_) => Value::Bytes(Bytes::from(req.value)),
    };
    let ttl = sanitize_ttl(req.ttl_seconds, engine.default_ttl_seconds)
        .map(cleis_core::TtlPolicy::with_ttl_seconds);

    match engine
        .route(&key)
        .txn_set(txn_id, key, Arc::new(value), ttl)
        .await
    {
        Ok(()) => {
            let resp = OkResponse { ok: true };
            Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
        }
        Err(e) => {
            session.active_txn = None;
            make_error_response(corr_id, ResponseCode::TxnConflict, &e.to_string())
        }
    }
}

pub(super) async fn dispatch_txn_delete(
    engine: &Engine,
    corr_id: u64,
    payload: &[u8],
    session: &mut Session,
) -> Frame {
    let txn_id = match session.active_txn {
        Some(id) => id,
        None => {
            return make_error_response(corr_id, ResponseCode::BadRequest, "no active transaction");
        }
    };
    let req: DeleteRequest = match decode_payload(payload) {
        Ok(r) => r,
        Err(f) => return f,
    };
    let key = Key::parse(&req.key);

    // Safety check: ensure the transaction doesn't grow unbounded
    let op_count = engine.txn_mgr.len(txn_id);
    if op_count >= MAX_TXN_OPS {
        warn!(
            corr_id,
            txn_id = txn_id.as_u64(),
            op_count,
            max = MAX_TXN_OPS,
            "transaction write buffer exceeded limit"
        );
        return make_error_response(
            corr_id,
            ResponseCode::BadRequest,
            &format!(
                "transaction write buffer exceeded limit of {} operations",
                MAX_TXN_OPS
            ),
        );
    }

    match engine.route(&key).txn_delete(txn_id, key).await {
        Ok(deleted) => {
            let resp = DeleteResponse { deleted };
            Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
        }
        Err(e) => {
            session.active_txn = None;
            make_error_response(corr_id, ResponseCode::TxnConflict, &e.to_string())
        }
    }
}

pub(super) async fn dispatch_txn_commit(
    engine: &Engine,
    corr_id: u64,
    session: &mut Session,
    ctx: &DispatchContext,
) -> Frame {
    let txn_id = match session.active_txn.take() {
        Some(id) => id,
        None => {
            return make_error_response(corr_id, ResponseCode::BadRequest, "no active transaction");
        }
    };

    // Snapshot the write set before commit consumes it (for WAL)
    let write_set = engine
        .txn_mgr
        .snapshot_write_set(txn_id)
        .unwrap_or_default();

    // Commit routes to any shard — the TransactionManager is global
    match engine
        .shard(cleis_core::ShardId(0))
        .txn_commit(txn_id)
        .await
    {
        Ok(commit_ts) => {
            // WAL append all committed writes
            for (key, intent) in &write_set {
                let shard = engine.route(key);
                let val_ref = intent.value.as_deref();
                let expires_at = intent.ttl.as_ref().and_then(|t| t.expires_at);
                engine.append_wal(shard.id, key, val_ref, commit_ts, expires_at);
            }

            // Notify LiveQuery subscribers of each committed write
            for (key, intent) in &write_set {
                let value = intent.value.clone();
                super::crud::notify_live_query(ctx, key, value, commit_ts.as_u64());
            }

            let resp = TxnCommitResponse {
                commit_ts: commit_ts.as_u64(),
            };
            Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
        }
        Err(e) => make_error_response(corr_id, ResponseCode::TxnConflict, &e.to_string()),
    }
}

pub(super) fn dispatch_txn_abort(engine: &Engine, corr_id: u64, session: &mut Session) -> Frame {
    let txn_id = match session.active_txn.take() {
        Some(id) => id,
        None => {
            return make_error_response(corr_id, ResponseCode::BadRequest, "no active transaction");
        }
    };
    match engine.txn_mgr.abort(txn_id) {
        Ok(()) => {
            let resp = OkResponse { ok: true };
            Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
        }
        Err(e) => make_error_response(
            corr_id,
            ResponseCode::InternalError,
            &format!("abort failed: {}", e),
        ),
    }
}

pub(super) async fn dispatch_txn_exec(
    engine: &Engine,
    corr_id: u64,
    payload: &[u8],
    session: &mut Session,
    ctx: &DispatchContext,
) -> Frame {
    let req: TxnExecRequest = match decode_payload(payload) {
        Ok(r) => r,
        Err(f) => return f,
    };

    if req.ops.is_empty() {
        warn!(
            corr_id,
            "invalid param received from client: TXN_EXEC with empty ops array"
        );
        return make_error_response(
            corr_id,
            ResponseCode::BadRequest,
            "TXN_EXEC requires at least one operation",
        );
    }

    if req.ops.len() > MAX_TXN_OPS {
        warn!(
            corr_id,
            count = req.ops.len(),
            max = MAX_TXN_OPS,
            "invalid param received from client: TXN_EXEC ops count exceeds limit"
        );
        return make_error_response(
            corr_id,
            ResponseCode::BadRequest,
            &format!(
                "TXN_EXEC too many operations: {} (max: {})",
                req.ops.len(),
                MAX_TXN_OPS
            ),
        );
    }

    // Estimate total batch memory for all SET operations
    let estimated_bytes: u64 = req
        .ops
        .iter()
        .filter(|op| op.op == "set")
        .map(|op| op.value.as_ref().map_or(0, |v| v.len() as u64) + PER_KEY_STORAGE_OVERHEAD)
        .sum::<u64>()
        .max(TXN_STATE_RESERVATION_BYTES); // minimum reservation for transaction overhead
    if let Some(err) = check_memory_pressure(engine, corr_id, estimated_bytes).await {
        return err;
    }

    // Per-key ACL check for all operations in the batch
    if ctx.acl.is_enabled()
        && let Some(ref username) = session.authenticated_user
    {
        for op in &req.ops {
            let cmd = if op.op == "set" {
                &Command::Set
            } else {
                &Command::Delete
            };
            if !ctx.acl.authorize(username, cmd, Some(&op.key)) {
                return make_error_response(
                    corr_id,
                    ResponseCode::PermissionDenied,
                    &format!("access denied for key '{}'", op.key),
                );
            }
        }
    }

    let is_continue = req.on_error.as_deref() == Some("continue");
    let mut results = Vec::with_capacity(req.ops.len());
    let mut batch_aborted = false;

    // Phase 1: Pre-commit validation of all operations
    for (idx, op) in req.ops.iter().enumerate() {
        let index = idx as u32;

        if let Some(_err_frame) = validate_key_nonempty(&op.key, corr_id) {
            results.push(TxnExecOpResult {
                index,
                ok: false,
                error: Some("key must not be empty".to_string()),
            });
            if !is_continue {
                batch_aborted = true;
                break;
            }
            continue;
        }

        if let Some(_err_frame) = validate_key_size(engine, &op.key, corr_id) {
            results.push(TxnExecOpResult {
                index,
                ok: false,
                error: Some(format!(
                    "key too large: {} bytes (max: {} bytes)",
                    op.key.len(),
                    engine.max_key_size
                )),
            });
            if !is_continue {
                batch_aborted = true;
                break;
            }
            continue;
        }

        if op.op == "set" {
            if let Some(ref val) = op.value {
                if let Some(_err_frame) = validate_value_size(engine, val, corr_id) {
                    results.push(TxnExecOpResult {
                        index,
                        ok: false,
                        error: Some(format!(
                            "value too large: {} bytes (max: {} bytes)",
                            val.len(),
                            engine.max_value_size
                        )),
                    });
                    if !is_continue {
                        batch_aborted = true;
                        break;
                    }
                    continue;
                }
            } else {
                results.push(TxnExecOpResult {
                    index,
                    ok: false,
                    error: Some("set operation missing value".to_string()),
                });
                if !is_continue {
                    batch_aborted = true;
                    break;
                }
                continue;
            }
        } else if op.op != "delete" {
            results.push(TxnExecOpResult {
                index,
                ok: false,
                error: Some(format!("unknown operation type: '{}'", op.op)),
            });
            if !is_continue {
                batch_aborted = true;
                break;
            }
            continue;
        }

        // Operation is syntactically valid
        results.push(TxnExecOpResult {
            index,
            ok: true,
            error: None,
        });
    }

    // If rollback mode and hit a validation error, return early without beginning a transaction
    if batch_aborted {
        let resp = TxnExecResponse {
            commit_ts: 0,
            ok: false,
            results,
        };
        return Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap();
    }

    let valid_ops_count = results.iter().filter(|r| r.ok).count();
    if valid_ops_count == 0 {
        // Continue mode, but everything failed validation
        let resp = TxnExecResponse {
            commit_ts: 0,
            ok: false,
            results,
        };
        return Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap();
    }

    // Phase 2: Create transaction and buffer writes
    let txn_id = engine.txn_mgr.begin(None); // no timeout needed, commits instantly

    for (idx, op) in req.ops.iter().enumerate() {
        if !results[idx].ok {
            continue; // Skip failed ops (only possible in continue mode)
        }

        let key = Key::parse(&op.key);

        if op.op == "set" {
            let raw_val = op.value.as_ref().unwrap();
            let value: Value = match rmp_serde::from_slice(raw_val) {
                Ok(v) => v,
                Err(_) => Value::Bytes(Bytes::from(raw_val.clone())),
            };
            let ttl = sanitize_ttl(op.ttl_seconds, engine.default_ttl_seconds)
                .map(cleis_core::TtlPolicy::with_ttl_seconds);

            let _ = engine.txn_mgr.buffer_write(
                txn_id,
                key,
                cleis_mvcc::WriteIntent {
                    value: Some(Arc::new(value)),
                    ttl,
                },
            );
        } else if op.op == "delete" {
            let _ = engine.txn_mgr.buffer_delete(txn_id, key);
        }
    }

    // Phase 3: Commit transaction via shard 0
    match engine
        .shard(cleis_core::ShardId(0))
        .txn_commit(txn_id)
        .await
    {
        Ok(commit_ts) => {
            // WAL append all committed ops
            for (idx, op) in req.ops.iter().enumerate() {
                if !results[idx].ok {
                    continue;
                }
                let key = Key::parse(&op.key);
                let shard = engine.route(&key);
                if op.op == "set" {
                    let raw_val = op.value.as_ref().unwrap();
                    let value: Value = match rmp_serde::from_slice(raw_val) {
                        Ok(v) => v,
                        Err(_) => Value::Bytes(Bytes::from(raw_val.clone())),
                    };
                    let expires_at =
                        sanitize_ttl(op.ttl_seconds, engine.default_ttl_seconds).map(|s| {
                            let ms = std::time::SystemTime::now()
                                .duration_since(std::time::UNIX_EPOCH)
                                .unwrap_or_default()
                                .as_millis() as u64
                                + s * 1000;
                            HLCTimestamp::from_u64(ms)
                        });
                    engine.append_wal(shard.id, &key, Some(&value), commit_ts, expires_at);
                } else if op.op == "delete" {
                    engine.append_wal(shard.id, &key, None, commit_ts, None);
                }
            }

            // Write-through committed ops to disk tier
            if let Some(ref dt) = ctx.disk_tier {
                for (idx, op) in req.ops.iter().enumerate() {
                    if !results[idx].ok {
                        continue;
                    }
                    if op.op == "set" {
                        if let Some(ref raw_val) = op.value {
                            let expires_at_ms =
                                sanitize_ttl(op.ttl_seconds, engine.default_ttl_seconds)
                                    .map(|s| {
                                        std::time::SystemTime::now()
                                            .duration_since(std::time::UNIX_EPOCH)
                                            .unwrap_or_default()
                                            .as_millis()
                                            as u64
                                            + s * 1000
                                    })
                                    .unwrap_or(0);
                            if let Err(e) = dt.put(op.key.as_bytes(), raw_val, expires_at_ms) {
                                warn!(corr_id, key = %op.key, error = %e, "TXN_EXEC disk tier write failed");
                            }
                        }
                    } else if op.op == "delete" {
                        let _ = dt.delete(op.key.as_bytes());
                    }
                }
            }
            // Notify LiveQuery subscribers of each committed operation
            for (idx, op) in req.ops.iter().enumerate() {
                if !results[idx].ok {
                    continue;
                }
                let key = Key::parse(&op.key);
                if op.op == "set" {
                    let raw_val = op.value.as_ref().unwrap();
                    let value: Value = match rmp_serde::from_slice(raw_val) {
                        Ok(v) => v,
                        Err(_) => Value::Bytes(Bytes::from(raw_val.clone())),
                    };
                    super::crud::notify_live_query(
                        ctx,
                        &key,
                        Some(Arc::new(value)),
                        commit_ts.as_u64(),
                    );
                } else if op.op == "delete" {
                    super::crud::notify_live_query(ctx, &key, None, commit_ts.as_u64());
                }
            }

            let resp = TxnExecResponse {
                commit_ts: commit_ts.as_u64(),
                ok: true,
                results,
            };
            Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
        }
        Err(_e) => {
            let resp = TxnExecResponse {
                commit_ts: 0,
                ok: false,
                results,
            };
            let payload = rmp_serde::to_vec_named(&resp).unwrap();
            Frame {
                correlation_id: corr_id,
                flags: FrameFlags::empty(),
                code: ResponseCode::Ok.code(),
                txn_id: None,
                payload: Bytes::from(payload),
            }
        }
    }
}
