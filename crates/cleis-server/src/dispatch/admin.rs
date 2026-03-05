use super::*;
use cleis_engine::Engine;

// ===== INFO handler =====

pub(super) fn dispatch_info(engine: &Engine, corr_id: u64, ctx: &DispatchContext) -> Frame {
    let snap = ctx.metrics.snapshot();
    let (disk_keys, disk_bytes) = match &ctx.disk_tier {
        Some(dt) => (dt.estimate_key_count(), dt.estimate_disk_bytes()),
        None => (0, 0),
    };
    let used = engine
        .memory_mgr
        .used_memory
        .load(std::sync::atomic::Ordering::Relaxed);
    let resp = InfoResponse {
        version: env!("CARGO_PKG_VERSION").to_string(),
        uptime_seconds: ctx.start_time.elapsed().as_secs(),
        connected_clients: snap.connections_active,
        used_memory_bytes: used,
        max_memory_bytes: engine.memory_mgr.max_memory,
        headroom_bytes: engine.memory_mgr.headroom,
        total_commands_processed: snap.commands_total,
        shard_count: engine.shards.len() as u64,
        eviction_policy: format!("{:?}", engine.memory_mgr.eviction_policy),
        worker_threads: tokio::runtime::Handle::current().metrics().num_workers() as u64,
        disk_tier_keys: disk_keys,
        disk_tier_bytes: disk_bytes,
    };
    Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
}

// ===== AUTH handler =====

pub(super) fn dispatch_auth(
    corr_id: u64,
    payload: &[u8],
    session: &mut crate::Session,
    ctx: &DispatchContext,
) -> Frame {
    if !ctx.acl.is_enabled() {
        // Auth is disabled — accept all connections
        let resp = AuthResponse {
            ok: true,
            error: None,
        };
        return Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap();
    }

    let req: AuthRequest = match decode_payload(payload) {
        Ok(r) => r,
        Err(f) => return f,
    };

    if ctx.acl.authenticate(&req.username, &req.password) {
        session.authenticated_user = Some(req.username);
        let resp = AuthResponse {
            ok: true,
            error: None,
        };
        Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
    } else {
        let resp = AuthResponse {
            ok: false,
            error: Some("authentication failed".to_string()),
        };
        Frame::response(corr_id, ResponseCode::AuthFailed.code(), &resp).unwrap()
    }
}

// ===== CLUSTER_INFO handler =====

pub(super) fn dispatch_cluster_info(corr_id: u64, _ctx: &DispatchContext) -> Frame {
    // In single-node mode, return just this node. In swarm mode, the
    // SwarmController would provide the full peer list.
    let resp = ClusterInfoResponse {
        node_count: 1,
        nodes: vec![ClusterNodeInfoEntry {
            node_id: 0,
            address: "localhost".to_string(),
            state: "Active".to_string(),
        }],
    };
    Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
}

// ===== DBSIZE handler =====

pub(super) fn dispatch_dbsize(engine: &Engine, corr_id: u64) -> Frame {
    let total: u64 = engine.shards.iter().map(|h| h.data.len() as u64).sum();
    let resp = DbSizeResponse { total_keys: total };
    Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
}

// ===== SLOWLOG handler =====

pub(super) fn dispatch_slowlog(corr_id: u64, payload: &[u8], ctx: &DispatchContext) -> Frame {
    let count = if payload.is_empty() {
        10
    } else {
        match decode_payload::<SlowLogRequestDto>(payload) {
            Ok(req) => {
                if req.count == 0 {
                    10
                } else {
                    req.count as usize
                }
            }
            Err(_) => 10,
        }
    };

    let entries = ctx.metrics.slow_log_entries(count);
    let resp = SlowLogResponseDto {
        entries: entries
            .into_iter()
            .map(|e| SlowLogEntryDto {
                id: e.id,
                timestamp: e.timestamp,
                duration_us: e.duration_us,
                command: e.command,
            })
            .collect(),
    };
    Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
}

// ===== CONFIG handler =====

pub(super) fn dispatch_config(corr_id: u64, ctx: &DispatchContext) -> Frame {
    let config_json = (ctx.config_summary)();
    let resp = ConfigResponseDto {
        config: config_json.to_string(),
    };
    Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
}

// ===== FLUSHDB handler =====

pub(super) fn dispatch_flushdb(engine: &Engine, corr_id: u64) -> Frame {
    let mut total: u64 = 0;
    for shard in engine.shards.iter() {
        total += shard.data.len() as u64;
        shard.data.clear();
    }
    let resp = FlushDbResponseDto {
        ok: true,
        keys_removed: total,
    };
    Frame::response(corr_id, ResponseCode::Ok.code(), &resp).unwrap()
}
