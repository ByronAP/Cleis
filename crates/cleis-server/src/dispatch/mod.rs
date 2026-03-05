//! Command dispatch logic for the CleisBin protocol.
//!
//! This module contains the core request routing logic that maps incoming
//! [`Frame`] commands to engine operations. Both the TCP (CleisBin) and
//! CQL query paths are handled here.
//!
//! Handler implementations are split across submodules:
//! - `crud`: PING, GET, SET, DELETE, EXISTS, replication
//! - `batch`: MGET, MSET
//! - `txn`: TXN_BEGIN, TXN_GET, TXN_SET, TXN_DELETE, TXN_EXEC, TXN_COMMIT, TXN_ABORT
//! - `cql`: QUERY, SUBSCRIBE
//! - `admin`: INFO, AUTH, CLUSTER_INFO

use crate::auth::AclManager;
use bytes::Bytes;
use cleis_admin::MetricsRegistry;
use cleis_cluster::SwarmController;
use cleis_codec::{Command, Frame, FrameFlags, ResponseCode};
use cleis_core::{HLCTimestamp, Key};
use cleis_engine::Engine;
use std::sync::{Arc, LazyLock};
use std::time::Instant;
use tracing::{debug, warn};

use crate::Session;
use crate::protocol::*;

// ===== Submodule declarations =====

mod admin;
mod batch;
mod cql;
mod crud;
mod txn;

use admin::*;
use batch::*;
use cql::*;
use crud::*;
use txn::*;

// ===== Shared types and constants =====

/// Context passed to dispatch containing shared server state.
pub struct DispatchContext {
    pub metrics: Arc<MetricsRegistry>,
    pub acl: Arc<AclManager>,
    pub start_time: Instant,
    /// Disk-backed cold storage tier (None if tiered_storage is disabled).
    pub disk_tier: Option<Arc<cleis_storage::DiskTier>>,
    /// Live query registry for push-based subscriptions.
    pub live_query: Arc<crate::live_query::LiveQueryRegistry>,
    /// Callback to get runtime config as JSON (passwords redacted).
    pub config_summary: Box<dyn Fn() -> serde_json::Value + Send + Sync>,
}

/// Pre-serialized OK response payload (avoids re-encoding `{ ok: true }` on every SET).
static OK_PAYLOAD: LazyLock<Bytes> = LazyLock::new(|| {
    let resp = OkResponse { ok: true };
    Bytes::from(rmp_serde::to_vec_named(&resp).unwrap())
});

/// Pre-serialized PONG response payload.
static PONG_PAYLOAD: LazyLock<Bytes> = LazyLock::new(|| {
    let resp = PongResponse {
        pong: "PONG".to_string(),
    };
    Bytes::from(rmp_serde::to_vec_named(&resp).unwrap())
});

// ===== Client-input validation constants =====

/// Maximum allowed TTL: 10 years in seconds.  Values above this are clamped.
const MAX_TTL_SECONDS: u64 = 10 * 365 * 24 * 3600; // ~315 million seconds
/// Maximum number of keys in a single MGET request.
const MAX_MGET_KEYS: usize = 10_000;
/// Maximum number of entries in a single MSET request.
const MAX_MSET_ENTRIES: usize = 10_000;
/// Maximum number of operations allowed in a single transaction (buffer size or TXN_EXEC batch size).
const MAX_TXN_OPS: usize = 10_000;

// ===== Shared validation helpers =====

/// Validate key size against engine limits. Returns an error frame if too large.
fn validate_key_size(engine: &Engine, key: &str, corr_id: u64) -> Option<Frame> {
    if key.len() > engine.max_key_size {
        Some(make_error_response(
            corr_id,
            ResponseCode::BadRequest,
            &format!(
                "key too large: {} bytes (max: {} bytes)",
                key.len(),
                engine.max_key_size
            ),
        ))
    } else {
        None
    }
}

/// Validate value size against engine limits. Returns an error frame if too large.
fn validate_value_size(engine: &Engine, value: &[u8], corr_id: u64) -> Option<Frame> {
    if value.len() > engine.max_value_size {
        Some(make_error_response(
            corr_id,
            ResponseCode::BadRequest,
            &format!(
                "value too large: {} bytes (max: {} bytes)",
                value.len(),
                engine.max_value_size
            ),
        ))
    } else {
        None
    }
}

/// Sanitize a TTL value from the client.  Returns `None` for 0 ("no TTL"),
/// clamps absurdly large values, and logs a warning for every adjustment.
fn sanitize_ttl(raw: Option<u64>, default_ttl: u64) -> Option<u64> {
    match raw {
        Some(0) => {
            // 0 means "no TTL" — fall through to default
            if default_ttl > 0 {
                Some(default_ttl)
            } else {
                None
            }
        }
        Some(s) if s > MAX_TTL_SECONDS => {
            warn!(
                ttl = s,
                max = MAX_TTL_SECONDS,
                "invalid param received from client: ttl_seconds exceeds max, clamped"
            );
            Some(MAX_TTL_SECONDS)
        }
        Some(s) => Some(s),
        None => {
            if default_ttl > 0 {
                Some(default_ttl)
            } else {
                None
            }
        }
    }
}

/// Validate that a key string is non-empty.
fn validate_key_nonempty(key: &str, corr_id: u64) -> Option<Frame> {
    if key.is_empty() {
        warn!(
            corr_id,
            "invalid param received from client: empty key string"
        );
        Some(make_error_response(
            corr_id,
            ResponseCode::BadRequest,
            "key must not be empty",
        ))
    } else {
        None
    }
}

/// Check memory pressure before a write. Uses atomic `try_reserve` to claim
/// the estimated bytes BEFORE the write, preventing TOCTOU races where N
/// concurrent connections all pass a non-atomic check and then collectively
/// blow past the memory limit.
///
/// When `try_reserve` fails, attempts eviction first (up to 3 rounds).
/// Returns `ServerBusy` only if eviction cannot free enough memory.
async fn check_memory_pressure(
    engine: &Engine,
    corr_id: u64,
    estimated_bytes: u64,
) -> Option<Frame> {
    if engine.memory_mgr.try_reserve(estimated_bytes) {
        // Reservation succeeded — memory is atomically claimed
        engine.memory_mgr.check_pressure();
        return None;
    }

    // Reservation failed — try eviction before rejecting.
    // Eviction writes cold data to disk tier, then frees tracked memory.
    // We re-check with try_reserve (including cgroup RSS gate) to ensure
    // we never approve a write that would push process RSS past the limit.
    for _round in 0..5 {
        let _freed = engine.memory_mgr.try_evict(&engine.shards).await;
        if engine.memory_mgr.try_reserve(estimated_bytes) {
            engine.memory_mgr.check_pressure();
            return None;
        }
    }

    // Eviction couldn't free enough — reject the write
    engine.memory_mgr.check_pressure();
    Some(make_error_response(
        corr_id,
        ResponseCode::ServerBusy,
        "OOM: memory limit reached, write rejected after eviction attempt",
    ))
}

/// Decode a MessagePack payload into a request type, returning an error frame on failure.
fn decode_payload<T: serde::de::DeserializeOwned>(payload: &[u8]) -> Result<T, Frame> {
    rmp_serde::from_slice(payload).map_err(|e| {
        warn!(
            "decode_payload failed: {} (payload len: {}, first 64 bytes: {:?})",
            e,
            payload.len(),
            &payload[..payload.len().min(64)]
        );
        Frame::empty_response(0, ResponseCode::BadRequest.code())
    })
}

/// Build a standard error response frame.
fn make_error_response(corr_id: u64, code: ResponseCode, msg: &str) -> Frame {
    let resp = ErrorResponse {
        error: msg.to_string(),
    };
    Frame::response(corr_id, code.code(), &resp)
        .unwrap_or(Frame::empty_response(corr_id, code.code()))
}

/// Extract raw bytes from a [`Value`] for the wire protocol.
///
/// For `Value::Bytes` (the most common case in simple GET/SET), returns
/// the inner bytes directly — no re-serialization, no double-packing.
/// For complex types (Map, List, etc.), serializes via msgpack.
fn value_to_raw_bytes(v: &cleis_core::Value) -> Vec<u8> {
    match v {
        cleis_core::Value::Bytes(b) => b.to_vec(),
        other => rmp_serde::to_vec(other).unwrap_or_default(),
    }
}

// ===== Main dispatch router =====

/// Lightweight struct for extracting just the key field from a payload.
#[derive(serde::Deserialize)]
struct KeyOnly {
    key: String,
}

/// Extract the primary key from a command payload for authorization checks.
///
/// Returns `Some(key)` for single-key commands, `None` for commands without
/// a key field (PING, AUTH, INFO, TXN_BEGIN/COMMIT/ABORT, SUBSCRIBE, etc.).
/// Multi-key commands (MGET/MSET/TXN_EXEC) return `None` here — their
/// dispatch handlers check per-key authorization individually.
fn extract_key_for_auth(cmd: &Command, payload: &[u8]) -> Option<String> {
    match cmd {
        Command::Get
        | Command::Set
        | Command::Delete
        | Command::Exists
        | Command::TxnGet
        | Command::TxnSet
        | Command::TxnDelete => {
            // All these payloads have a `key: String` field
            rmp_serde::from_slice::<KeyOnly>(payload)
                .ok()
                .map(|k| k.key)
        }
        // Multi-key and keyless commands
        _ => None,
    }
}

/// Dispatch an incoming frame to the appropriate engine operation.
///
/// Routes based on the frame's command code. Handles basic CRUD, batch
/// operations (MGET/MSET), transactions, and CQL queries. Returns a
/// response frame ready to send back to the client.
///
/// When a `SwarmController` is provided, write operations trigger async
/// replication to all peer nodes after the local write succeeds.
pub async fn dispatch(
    engine: &Engine,
    frame: Frame,
    session: &mut Session,
    swarm: Option<Arc<SwarmController>>,
    ctx: &DispatchContext,
) -> Frame {
    let corr_id = frame.correlation_id;

    let cmd = match Command::from_code(frame.code) {
        Ok(c) => c,
        Err(_) => {
            debug!(corr_id, code = frame.code, "unknown command code");
            return make_error_response(corr_id, ResponseCode::BadRequest, "unknown command");
        }
    };

    let cmd_name = cmd.name();
    let t0 = std::time::Instant::now();
    debug!(corr_id, cmd = cmd_name, flags = ?frame.flags, "dispatch request");

    // ===== Auth gating =====
    // When ACL is enabled, reject all commands except PING and AUTH
    // unless the session is authenticated.
    if ctx.acl.is_enabled()
        && session.authenticated_user.is_none()
        && !matches!(cmd, Command::Ping | Command::Auth)
    {
        warn!(
            corr_id,
            cmd = cmd_name,
            "auth required: unauthenticated client"
        );
        ctx.metrics.inc_command(cmd_name);
        ctx.metrics.inc_error(cmd_name, "AuthRequired");
        return make_error_response(
            corr_id,
            ResponseCode::AuthRequired,
            "authentication required — use AUTH command first",
        );
    }

    // ===== Authorization check (command + key) =====
    // For authenticated sessions, verify the user has permission for this command
    // and the target key (if applicable). Extracts key from payload for single-key
    // commands. Multi-key commands (MGET/MSET/TXN_EXEC) check keys individually
    // inside their respective dispatch handlers.
    if ctx.acl.is_enabled()
        && let Some(ref username) = session.authenticated_user
    {
        let extracted_key = extract_key_for_auth(&cmd, &frame.payload);
        if !ctx.acl.authorize(username, &cmd, extracted_key.as_deref()) {
            warn!(
                corr_id, cmd = cmd_name, user = %username,
                key = extracted_key.as_deref().unwrap_or("(none)"),
                "permission denied"
            );
            ctx.metrics.inc_command(cmd_name);
            ctx.metrics.inc_error(cmd_name, "PermissionDenied");
            return make_error_response(
                corr_id,
                ResponseCode::PermissionDenied,
                "permission denied for this command",
            );
        }
    }

    let resp = match cmd {
        // ===== Basic operations =====
        Command::Ping => dispatch_ping(corr_id),

        Command::Get => dispatch_get(engine, corr_id, &frame.payload, ctx),

        Command::Set => {
            dispatch_set(
                engine,
                corr_id,
                &frame.payload,
                frame.flags,
                swarm.clone(),
                ctx,
            )
            .await
        }

        Command::Delete => {
            dispatch_delete(
                engine,
                corr_id,
                &frame.payload,
                frame.flags,
                swarm.clone(),
                ctx,
            )
            .await
        }

        Command::Exists => dispatch_exists(engine, corr_id, &frame.payload).await,

        // ===== Batch operations =====
        Command::MGet => dispatch_mget(engine, corr_id, &frame.payload, session, ctx).await,

        Command::MSet => {
            dispatch_mset(
                engine,
                corr_id,
                &frame.payload,
                frame.flags,
                swarm.clone(),
                session,
                ctx,
            )
            .await
        }

        // ===== Transaction operations =====
        Command::TxnBegin => dispatch_txn_begin(engine, corr_id, &frame.payload, session).await,

        Command::TxnGet => dispatch_txn_get(engine, corr_id, &frame.payload, session).await,

        Command::TxnSet => dispatch_txn_set(engine, corr_id, &frame.payload, session).await,

        Command::TxnDelete => dispatch_txn_delete(engine, corr_id, &frame.payload, session).await,

        Command::TxnExec => dispatch_txn_exec(engine, corr_id, &frame.payload, session, ctx).await,

        Command::TxnCommit => dispatch_txn_commit(engine, corr_id, session, ctx).await,

        Command::TxnAbort => dispatch_txn_abort(engine, corr_id, session),

        // ===== CQL operations =====
        Command::Query => dispatch_query(engine, corr_id, &frame.payload).await,

        Command::Subscribe => {
            dispatch_subscribe(engine, corr_id, &frame.payload, ctx, session).await
        }

        Command::Unsubscribe => {
            // Unregister the active subscription from the LiveQueryRegistry
            if let Some(sub_id) = session.subscription_id.take() {
                ctx.live_query.unregister(sub_id);
            }
            // Drop the receiver so the streaming loop exits
            session.subscription_rx = None;
            Frame {
                correlation_id: corr_id,
                flags: FrameFlags::empty(),
                code: ResponseCode::Ok.code(),
                txn_id: None,
                payload: OK_PAYLOAD.clone(),
            }
        }

        Command::Info => dispatch_info(engine, corr_id, ctx),

        Command::Auth => dispatch_auth(corr_id, &frame.payload, session, ctx),

        Command::ClusterInfo => dispatch_cluster_info(corr_id, ctx),

        Command::DbSize => dispatch_dbsize(engine, corr_id),

        Command::SlowLog => dispatch_slowlog(corr_id, &frame.payload, ctx),

        Command::Config => dispatch_config(corr_id, ctx),

        Command::FlushDb => dispatch_flushdb(engine, corr_id),
    };

    // ===== Post-dispatch metrics =====
    let elapsed = t0.elapsed();
    ctx.metrics.inc_command(cmd_name);
    ctx.metrics.record_latency(elapsed.as_micros() as u64);

    // Track errors by response code
    if let Ok(rc) = ResponseCode::from_code(resp.code)
        && rc != ResponseCode::Ok
        && rc != ResponseCode::NotFound
    {
        ctx.metrics.inc_error(cmd_name, &format!("{:?}", rc));
    }

    // Slow log: requests taking > 10ms
    if elapsed.as_millis() > 10 {
        ctx.metrics
            .record_slow(cmd_name, elapsed.as_micros() as u64);
        debug!(
            corr_id,
            cmd = cmd_name,
            elapsed_ms = elapsed.as_millis() as u64,
            "slow request"
        );
    }

    // Periodic memory pressure check (time-based, e.g., every 100ms)
    // Avoids checking too frequently or too rarely depending on throughput.
    static LAST_MEMORY_CHECK: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let now = cleis_core::timestamp::system_time_ms();
    let last = LAST_MEMORY_CHECK.load(std::sync::atomic::Ordering::Relaxed);
    if now > last + 100 {
        // 100ms interval
        LAST_MEMORY_CHECK.store(now, std::sync::atomic::Ordering::Relaxed);
        engine.memory_mgr.check_pressure();
    }

    debug!(
        corr_id,
        cmd = cmd_name,
        response_code = resp.code,
        elapsed_us = elapsed.as_micros() as u64,
        "dispatch response"
    );
    resp
}
