//! Admin HTTP server providing health checks, metrics, dashboard, and stats API.
//!
//! Endpoints:
//!
//! - `GET /health` — Returns 200 OK if healthy, 503 if under memory pressure.
//! - `GET /metrics` — Prometheus / OpenMetrics text exposition format.
//! - `GET /api/stats` — Full JSON stats for the dashboard.
//! - `GET /api/slowlog` — Recent slow log entries.
//! - `DELETE /api/slowlog` — Clear slow log and latency histogram.
//! - `GET /api/indexes` — List secondary indexes.
//! - `GET /api/config` — Runtime configuration (redacted).
//! - `POST /api/snapshot` — Trigger an immediate persistence snapshot.
//! - `GET /api/clients` — Connected client session list.
//! - `GET /` — Embedded dashboard SPA.

use crate::MetricsRegistry;
use crate::dashboard;
use axum::{
    Router,
    extract::{Query, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{get, post},
};
use std::sync::Arc;

/// Information about a connected client session.
#[derive(Debug, Clone, serde::Serialize)]
pub struct ClientInfo {
    pub remote_addr: String,
    pub authenticated_user: Option<String>,
    pub connected_seconds: u64,
    pub commands_processed: u64,
}

/// Shard info callback: `Vec<(shard_id, primary_node, replica_nodes)>`.
type ShardInfoFn = Box<dyn Fn() -> Vec<(u32, u64, Vec<u64>)> + Send + Sync>;
/// Index info callback: `Vec<(name, collection, field, type, cardinality)>`.
type IndexInfoFn = Box<dyn Fn() -> Vec<(String, String, String, String, u64)> + Send + Sync>;

/// Shared state for admin HTTP handlers.
pub struct AdminState {
    pub metrics: Arc<MetricsRegistry>,
    /// Callback to get memory stats: (used_bytes, max_bytes, txn_buffer_bytes, active_txns)
    pub memory_stats: Box<dyn Fn() -> (u64, u64, u64, usize) + Send + Sync>,
    /// Callback to get shard info: Vec<(shard_id, primary_node, replica_nodes)>
    pub shard_info: ShardInfoFn,
    /// Callback to get cluster node info: Vec<(node_id, address, state)>
    pub node_info: Box<dyn Fn() -> Vec<(u64, String, String)> + Send + Sync>,
    /// Callback to get total key count across all shards.
    pub total_keys: Box<dyn Fn() -> u64 + Send + Sync>,
    /// Callback to get secondary index info: Vec<(name, collection, field, type, cardinality)>
    pub index_info: IndexInfoFn,
    /// Callback to get runtime config as JSON (passwords redacted).
    pub config_summary: Box<dyn Fn() -> serde_json::Value + Send + Sync>,
    /// Callback to trigger a persistence snapshot.
    pub snapshot_trigger: Box<dyn Fn() + Send + Sync>,
    /// Callback to get connected client list.
    pub client_list: Box<dyn Fn() -> Vec<ClientInfo> + Send + Sync>,
    /// Callback to get live query subscription count.
    pub live_query_count: Box<dyn Fn() -> usize + Send + Sync>,
    /// Callback to get disk tier stats: Option<(keys, bytes)>
    pub disk_tier_stats: Box<dyn Fn() -> Option<(u64, u64)> + Send + Sync>,
}

/// Build the admin HTTP router with health, metrics, stats API, and dashboard.
pub fn admin_router(state: Arc<AdminState>) -> Router {
    Router::new()
        .route("/health", get(health_handler))
        .route("/metrics", get(metrics_handler))
        .route("/api/stats", get(stats_handler))
        .route(
            "/api/slowlog",
            get(slowlog_handler).delete(slowlog_reset_handler),
        )
        .route("/api/indexes", get(indexes_handler))
        .route("/api/config", get(config_handler))
        .route("/api/snapshot", post(snapshot_handler))
        .route("/api/clients", get(clients_handler))
        .fallback(get(dashboard::dashboard_handler))
        .with_state(state)
}

/// Health check endpoint.
///
/// Returns 200 if healthy, 503 if memory usage exceeds 95% of the configured limit.
async fn health_handler(State(state): State<Arc<AdminState>>) -> impl IntoResponse {
    let (used, max, txn_buf, _active_txns) = (state.memory_stats)();

    let status = if max > 0 {
        let total = used + txn_buf;
        let pct = total as f64 / max as f64 * 100.0;
        if pct >= 95.0 { "degraded" } else { "ok" }
    } else {
        "ok" // unlimited memory
    };

    let body = serde_json::json!({
        "status": status,
        "uptime_seconds": state.metrics.start_time.elapsed().as_secs(),
        "memory": {
            "used_bytes": used,
            "txn_buffer_bytes": txn_buf,
            "max_bytes": max,
        },
    });

    let code = if status == "ok" {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };

    (code, axum::Json(body))
}

/// Prometheus metrics endpoint.
///
/// Returns all metrics in Prometheus text exposition format.
async fn metrics_handler(State(state): State<Arc<AdminState>>) -> impl IntoResponse {
    let (used, max, txn_buf, active_txns) = (state.memory_stats)();
    let text = state
        .metrics
        .prometheus_text(used, max, txn_buf, active_txns);
    (
        StatusCode::OK,
        [("content-type", "text/plain; version=0.0.4; charset=utf-8")],
        text,
    )
}

/// Full stats API endpoint for the dashboard.
///
/// Returns aggregated JSON with all metrics, latency, throughput, and cluster data.
async fn stats_handler(State(state): State<Arc<AdminState>>) -> impl IntoResponse {
    let (used, max, txn_buf, active_txns) = (state.memory_stats)();
    let snap = state.metrics.snapshot();
    let shards = (state.shard_info)();
    let nodes = (state.node_info)();
    let latency = state.metrics.latency_snapshot();
    let ops = state.metrics.ops_rate_snapshot();
    let total_keys = (state.total_keys)();
    let subscriptions = (state.live_query_count)();
    let disk = (state.disk_tier_stats)();
    let per_cmd = state.metrics.per_command_snapshot();
    let per_err = state.metrics.per_command_error_snapshot();

    let total = used + txn_buf;
    let status = if max > 0 && (total as f64 / max as f64 * 100.0) >= 95.0 {
        "degraded"
    } else {
        "ok"
    };

    let body = serde_json::json!({
        "status": status,
        "version": env!("CARGO_PKG_VERSION"),
        "uptime_seconds": state.metrics.start_time.elapsed().as_secs(),
        "memory": {
            "used_bytes": used,
            "max_bytes": max,
            "txn_buffer_bytes": txn_buf,
        },
        "connections_active": snap.connections_active,
        "connections_total": snap.connections_total,
        "commands_total": snap.commands_total,
        "total_keys": total_keys,
        "active_transactions": active_txns,
        "active_subscriptions": subscriptions,
        "throughput": {
            "bytes_received": snap.bytes_received,
            "bytes_sent": snap.bytes_sent,
            "queries_total": snap.queries_total,
        },
        "ops_rate": {
            "ops_1s": ops.ops_per_sec_1s,
            "ops_5s": ops.ops_per_sec_5s,
            "ops_15s": ops.ops_per_sec_15s,
        },
        "latency": {
            "p50_us": latency.p50_us,
            "p95_us": latency.p95_us,
            "p99_us": latency.p99_us,
            "p999_us": latency.p999_us,
            "max_us": latency.max_us,
            "avg_us": latency.avg_us,
            "samples": latency.sample_count,
        },
        "transactions": {
            "begins": snap.txn_begins,
            "commits": snap.txn_commits,
            "aborts": snap.txn_aborts,
            "conflicts": snap.txn_conflicts,
        },
        "evictions": snap.evictions,
        "slow_requests": snap.slow_requests,
        "disk_tier": disk.map(|(keys, bytes)| serde_json::json!({
            "keys": keys,
            "bytes": bytes,
            "reads": snap.disk_reads,
            "writes": snap.disk_writes,
            "evictions": snap.disk_evictions,
        })),
        "per_command": per_cmd.iter().map(|(cmd, count)| {
            serde_json::json!({"command": cmd, "count": count})
        }).collect::<Vec<_>>(),
        "per_command_errors": per_err.iter().map(|(key, count)| {
            let (cmd, err) = key.split_once(':').unwrap_or((key, "unknown"));
            serde_json::json!({"command": cmd, "error": err, "count": count})
        }).collect::<Vec<_>>(),
        "shards": shards.iter().map(|(id, primary, replicas)| {
            serde_json::json!({
                "shard_id": id,
                "primary_node": primary,
                "replica_nodes": replicas,
            })
        }).collect::<Vec<_>>(),
        "nodes": nodes.iter().map(|(id, addr, state)| {
            serde_json::json!({
                "node_id": id,
                "address": addr,
                "state": state,
            })
        }).collect::<Vec<_>>(),
        "indexes": (state.index_info)().iter().map(|(name, collection, field, idx_type, keys)| {
            serde_json::json!({
                "name": name,
                "collection": collection,
                "field": field,
                "type": idx_type,
                "keys": keys,
            })
        }).collect::<Vec<_>>(),
    });

    axum::Json(body)
}

#[derive(serde::Deserialize)]
struct SlowlogParams {
    count: Option<usize>,
}

/// Slow log retrieval endpoint.
async fn slowlog_handler(
    State(state): State<Arc<AdminState>>,
    Query(params): Query<SlowlogParams>,
) -> impl IntoResponse {
    let entries = state.metrics.slow_log_entries(params.count.unwrap_or(10));
    let body: Vec<serde_json::Value> = entries
        .iter()
        .map(|e| {
            serde_json::json!({
                "id": e.id,
                "timestamp": e.timestamp,
                "duration_us": e.duration_us,
                "command": e.command,
            })
        })
        .collect();
    axum::Json(serde_json::json!({ "entries": body }))
}

/// Slow log reset endpoint.
async fn slowlog_reset_handler(State(state): State<Arc<AdminState>>) -> impl IntoResponse {
    state.metrics.reset_slow_log();
    axum::Json(serde_json::json!({ "ok": true }))
}

#[derive(serde::Deserialize)]
struct IndexParams {
    collection: Option<String>,
}

/// Index listing endpoint.
async fn indexes_handler(
    State(state): State<Arc<AdminState>>,
    Query(params): Query<IndexParams>,
) -> impl IntoResponse {
    let all = (state.index_info)();
    let filtered: Vec<_> = match &params.collection {
        Some(c) if !c.is_empty() => all.iter().filter(|(_, coll, _, _, _)| coll == c).collect(),
        _ => all.iter().collect(),
    };
    let body: Vec<serde_json::Value> = filtered
        .iter()
        .map(|(name, coll, field, itype, card)| {
            serde_json::json!({
                "name": name,
                "collection": coll,
                "field_path": field,
                "index_type": itype,
                "estimated_keys": card,
            })
        })
        .collect();
    axum::Json(serde_json::json!({ "indexes": body }))
}

/// Runtime configuration endpoint (read-only, passwords redacted).
async fn config_handler(State(state): State<Arc<AdminState>>) -> impl IntoResponse {
    let config = (state.config_summary)();
    axum::Json(config)
}

/// Snapshot trigger endpoint.
async fn snapshot_handler(State(state): State<Arc<AdminState>>) -> impl IntoResponse {
    (state.snapshot_trigger)();
    axum::Json(serde_json::json!({ "ok": true, "message": "snapshot triggered" }))
}

/// Connected clients endpoint.
async fn clients_handler(State(state): State<Arc<AdminState>>) -> impl IntoResponse {
    let clients = (state.client_list)();
    let body: Vec<serde_json::Value> = clients
        .iter()
        .map(|c| {
            serde_json::json!({
                "remote_addr": c.remote_addr,
                "authenticated_user": c.authenticated_user,
                "connected_seconds": c.connected_seconds,
                "commands_processed": c.commands_processed,
            })
        })
        .collect();
    axum::Json(serde_json::json!({ "clients": body }))
}

/// Spawn the admin HTTP server on the given port.
///
/// If `tls_config` is provided, serves over HTTPS using `axum-server`.
/// Otherwise, serves over plaintext HTTP.
///
/// Returns a [`tokio::task::JoinHandle`] — dropping it stops the server.
pub async fn spawn_admin_http(
    port: u16,
    state: Arc<AdminState>,
    tls_config: Option<Arc<rustls::ServerConfig>>,
) -> Result<tokio::task::JoinHandle<()>, Box<dyn std::error::Error>> {
    let app = admin_router(state);
    let addr = std::net::SocketAddr::from(([0, 0, 0, 0], port));

    if let Some(tls) = tls_config {
        let rustls_config = axum_server::tls_rustls::RustlsConfig::from_config(tls);
        tracing::info!("Admin HTTPS listening on 0.0.0.0:{port} (/health, /metrics, /api/*, /)");
        let handle = tokio::spawn(async move {
            if let Err(e) = axum_server::bind_rustls(addr, rustls_config)
                .serve(app.into_make_service())
                .await
            {
                tracing::error!("Admin HTTPS server error: {e}");
            }
        });
        Ok(handle)
    } else {
        tracing::info!("Admin HTTP listening on 0.0.0.0:{port} (/health, /metrics, /api/*, /)");
        let listener = tokio::net::TcpListener::bind(addr).await?;
        let handle = tokio::spawn(async move {
            if let Err(e) = axum::serve(listener, app).await {
                tracing::error!("Admin HTTP server error: {e}");
            }
        });
        Ok(handle)
    }
}
