//! Cleis TCP server.
//!
//! This crate provides the network-facing entry point for Cleis. It binds
//! TCP (CleisBin wire protocol), gRPC (admin/cluster), and QUIC listeners,
//! then delegates command processing to the [`dispatch`] module.
//!
//! # Modules
//!
//! - [`dispatch`] — Routes incoming frames to engine operations.
//! - [`protocol`] — Wire protocol request/response DTO types.
//! - `config` — Server configuration (`cleis.toml`).
//! - [`grpc_admin`] — Admin gRPC service (metrics, cluster management).
//! - [`grpc_cluster`] — Internal cluster gRPC service.
//! - [`auth`] — Authentication and ACL.
//! - [`quic`] — QUIC transport layer.
//! - [`tls`] — TLS configuration and certificate loading.
//! - [`connection`] — Per-connection request/response loop.
//! - [`shutdown`] — Graceful shutdown and data flushing.

use cleis_cluster::SwarmController;
use cleis_codec::FrameCodec;
use cleis_core::TxnId;
use cleis_engine::Engine;
use config::{ClusterMode, PeerTransportConfig};
use dispatch::DispatchContext;
use futures::SinkExt;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tokio_util::codec::Framed;
use tracing::{error, info, warn};

mod config;
pub use config::ServerConfig;

pub mod auth;
pub mod connection;
pub mod dispatch;
pub mod grpc_admin;
pub mod grpc_cluster;
pub mod live_query;
pub mod migration;
pub mod protocol;
pub mod quic;
pub mod raft_loop;
pub mod shutdown;
pub mod tls;

/// Per-connection session state.
///
/// Tracks the active transaction (if any) for this client connection.
/// At most one transaction may be active at a time per connection.
pub struct Session {
    /// The currently active transaction on this connection (at most one).
    pub(crate) active_txn: Option<TxnId>,
    /// The authenticated username for this connection (None = not yet authenticated).
    pub(crate) authenticated_user: Option<String>,
    /// Total number of transactions committed/aborted on this connection.
    pub(crate) txn_count: u64,
    /// Maximum transactions allowed on this connection (0 = unlimited).
    pub(crate) max_transactions: u64,
    /// Active LiveQuery subscription receiver for TCP streaming.
    pub(crate) subscription_rx: Option<tokio::sync::mpsc::Receiver<live_query::WriteEvent>>,
    /// Active LiveQuery subscription ID for cleanup on disconnect.
    pub(crate) subscription_id: Option<live_query::SubscriptionId>,
}

impl Session {
    /// Create a new session with no active transaction.
    pub fn new() -> Self {
        Session {
            active_txn: None,
            authenticated_user: None,
            txn_count: 0,
            max_transactions: 0,
            subscription_rx: None,
            subscription_id: None,
        }
    }
}

impl Default for Session {
    fn default() -> Self {
        Self::new()
    }
}

/// Server entry point.
///
/// Starts all listeners (TCP/TLS, gRPC, QUIC, admin HTTP) and runs them
/// concurrently. Delegates to helper functions for each subsystem.
pub async fn run(config: ServerConfig) -> Result<(), Box<dyn std::error::Error>> {
    let (engine, metrics, disk_tier, dispatch_ctx) = init_engine_and_context(&config).await?;
    spawn_admin_server(&config, &engine, &metrics, &disk_tier, &dispatch_ctx).await?;

    let rustls_config = init_tls()?;
    let tls_acceptor = TlsAcceptor::from(rustls_config.clone());

    let swarm_controller = init_swarm(&config, &engine, &disk_tier).await?;
    spawn_grpc_and_raft(&config, &engine, &metrics).await?;
    spawn_quic(
        &config,
        &engine,
        &rustls_config,
        &swarm_controller,
        &dispatch_ctx,
    );
    spawn_memory_diagnostics(&engine);

    let tcp_listener = bind_tcp(&config).await?;
    let tcp_plaintext_listener = bind_tcp_plaintext(&config).await?;

    let conn_semaphore = Arc::new(tokio::sync::Semaphore::new(config.server.max_connections));
    info!(
        "Connection limit: {} concurrent connections",
        config.server.max_connections
    );

    let tcp_max_frame = config.engine.max_value_size_bytes as u32 + 1024; // value + msgpack overhead

    run_accept_loop(
        &config,
        &engine,
        &metrics,
        &swarm_controller,
        &dispatch_ctx,
        tcp_listener,
        tcp_plaintext_listener,
        tls_acceptor,
        conn_semaphore,
        tcp_max_frame,
    )
    .await?;

    // Graceful shutdown
    tracing::info!("Received shutdown signal, flushing data to disk...");
    shutdown::flush_on_shutdown(&engine, &disk_tier);

    Ok(())
}

// ── Engine + context initialization ─────────────────────────────────────

async fn init_engine_and_context(
    config: &ServerConfig,
) -> Result<
    (
        Arc<Engine>,
        Arc<cleis_admin::MetricsRegistry>,
        Option<Arc<cleis_storage::DiskTier>>,
        Arc<DispatchContext>,
    ),
    Box<dyn std::error::Error>,
> {
    let resolved_mode = config.engine.execution_mode.resolve();
    info!(
        "Engine mode: {:?} (resolved from {:?}, {} CPUs available)",
        resolved_mode,
        config.engine.execution_mode,
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
    );

    let eviction_policy = match config.engine.eviction_policy {
        crate::config::EvictionPolicyConfig::NoEviction => cleis_engine::EvictionPolicy::NoEviction,
        crate::config::EvictionPolicyConfig::VolatileTtl => {
            cleis_engine::EvictionPolicy::VolatileTtl
        }
        crate::config::EvictionPolicyConfig::AllKeysLru => {
            cleis_engine::EvictionPolicy::AllKeysLru {
                sample_size: config.engine.eviction_sample_size,
            }
        }
        crate::config::EvictionPolicyConfig::AllKeysLfu => {
            cleis_engine::EvictionPolicy::AllKeysLfu {
                sample_size: config.engine.eviction_sample_size,
            }
        }
    };

    // Tiered cold storage (sled) — must be created BEFORE engine
    let disk_tier = init_disk_tier(config);

    // WAL + snapshot storage backend
    let wal_storage = init_wal(config);

    // Eviction and TTL callbacks
    let on_evict: Option<cleis_engine::EvictFn> = disk_tier.as_ref().map(|dt| {
        let dt = dt.clone();
        Arc::new(move |key: &[u8], value: &[u8], expires_at_ms: u64| {
            if let Err(e) = dt.put(key, value, expires_at_ms) {
                tracing::warn!(error = %e, "eviction cold-storage write failed");
            }
        }) as cleis_engine::EvictFn
    });

    let on_expire: Option<cleis_engine::ExpireFn> = disk_tier.as_ref().map(|dt| {
        let dt = dt.clone();
        Arc::new(move |key: &[u8]| {
            if let Err(e) = dt.delete(key) {
                tracing::warn!(error = %e, "TTL-expiry cold-storage delete failed");
            }
        }) as cleis_engine::ExpireFn
    });

    let live_query_registry = Arc::new(live_query::LiveQueryRegistry::new());

    let on_ttl_delete: Option<cleis_engine::TtlDeleteFn> = {
        let lq = live_query_registry.clone();
        Some(
            Arc::new(move |key: &cleis_core::Key, ts: cleis_core::HLCTimestamp| {
                if lq.is_empty() {
                    return;
                }
                let key_str = key.to_string();
                let collection = key_str.split(':').next().unwrap_or(&key_str).to_string();
                let event = live_query::WriteEvent {
                    collection,
                    key: key.clone(),
                    value: None,
                    commit_ts: ts.as_u64(),
                };
                let lq = lq.clone();
                tokio::spawn(async move {
                    lq.notify_write(event).await;
                });
            }) as cleis_engine::TtlDeleteFn,
        )
    };

    let engine = Engine::start(cleis_engine::engine::EngineConfig {
        shard_count: config.engine.shard_count,
        node_id: cleis_core::NodeId(config.cluster.node_id),
        channel_capacity: config.engine.shard_channel_capacity,
        max_memory: config.memory.max_memory_bytes,
        default_txn_timeout: std::time::Duration::from_secs(30),
        inline_writes: resolved_mode.inline_writes(),
        max_key_size: config.engine.max_key_size_bytes,
        max_value_size: config.engine.max_value_size_bytes,
        default_ttl_seconds: config.engine.default_ttl_seconds,
        eviction_policy,
        on_evict,
        on_expire,
        on_ttl_delete,
        storage: wal_storage,
        snapshot_interval: std::time::Duration::from_secs(config.storage.snapshot_interval_secs),
    });

    let engine = Arc::new(engine);
    let metrics = Arc::new(cleis_admin::MetricsRegistry::new());
    let acl = Arc::new(auth::AclManager::new(&auth::AuthConfig::default()));

    let config_for_dispatch = config.clone();
    let dispatch_ctx = Arc::new(DispatchContext {
        metrics: metrics.clone(),
        acl: acl.clone(),
        start_time: Instant::now(),
        disk_tier: disk_tier.clone(),
        live_query: live_query_registry,
        config_summary: Box::new(move || {
            serde_json::json!({
                "server": {
                    "bind_address": config_for_dispatch.server.bind_address,
                    "port": config_for_dispatch.server.port,
                    "grpc_port": config_for_dispatch.server.grpc_port,
                    "admin_port": config_for_dispatch.server.admin_port,
                    "max_connections": config_for_dispatch.server.max_connections,
                    "session_idle_timeout_secs": config_for_dispatch.server.session_idle_timeout_secs,
                    "worker_threads": config_for_dispatch.server.worker_threads,
                },
                "engine": {
                    "shard_count": config_for_dispatch.engine.shard_count,
                    "execution_mode": format!("{:?}", config_for_dispatch.engine.execution_mode),
                    "max_key_size_bytes": config_for_dispatch.engine.max_key_size_bytes,
                    "max_value_size_bytes": config_for_dispatch.engine.max_value_size_bytes,
                    "default_ttl_seconds": config_for_dispatch.engine.default_ttl_seconds,
                    "eviction_policy": format!("{:?}", config_for_dispatch.engine.eviction_policy),
                },
                "memory": {
                    "max_memory_bytes": config_for_dispatch.memory.max_memory_bytes,
                },
                "cluster": {
                    "mode": format!("{:?}", config_for_dispatch.cluster.mode),
                    "node_id": config_for_dispatch.cluster.node_id,
                    "sync_port": config_for_dispatch.cluster.sync_port,
                    "peer_count": config_for_dispatch.cluster.peer_nodes.len(),
                },
                "storage": {
                    "tiered_storage": config_for_dispatch.storage.tiered_storage,
                    "data_dir": config_for_dispatch.storage.data_dir,
                    "wal_enabled": config_for_dispatch.storage.wal_enabled,
                    "snapshot_interval_secs": config_for_dispatch.storage.snapshot_interval_secs,
                },
                "logging": {
                    "level": config_for_dispatch.logging.level,
                },
            })
        }),
    });

    Ok((engine, metrics, disk_tier, dispatch_ctx))
}

fn init_disk_tier(config: &ServerConfig) -> Option<Arc<cleis_storage::DiskTier>> {
    if config.storage.tiered_storage {
        match cleis_storage::DiskTier::open(std::path::Path::new(&config.storage.data_dir)) {
            Ok(tier) => {
                tracing::info!("Tiered cold storage enabled at {}", config.storage.data_dir);
                Some(Arc::new(tier))
            }
            Err(e) => {
                tracing::warn!(
                    "Failed to open tiered storage at {}: {}. Proceeding without disk tier.",
                    config.storage.data_dir,
                    e
                );
                None
            }
        }
    } else {
        tracing::info!("Tiered cold storage disabled");
        None
    }
}

fn init_wal(config: &ServerConfig) -> Option<Arc<dyn cleis_storage::StorageBackend>> {
    if config.storage.wal_enabled {
        let wal_dir = std::path::Path::new(&config.storage.data_dir).join("wal");
        match cleis_storage::WalBackend::new(
            &wal_dir,
            config.cluster.node_id,
            cleis_storage::wal::DEFAULT_MAX_WAL_FILE_SIZE,
        ) {
            Ok(backend) => {
                tracing::info!("WAL persistence enabled at {}", wal_dir.display());
                Some(Arc::new(backend) as Arc<dyn cleis_storage::StorageBackend>)
            }
            Err(e) => {
                tracing::warn!(
                    "Failed to initialize WAL at {}: {}. Running without persistence.",
                    wal_dir.display(),
                    e
                );
                None
            }
        }
    } else {
        tracing::info!("WAL persistence disabled");
        None
    }
}

fn init_tls() -> Result<Arc<rustls::ServerConfig>, Box<dyn std::error::Error>> {
    let tls_config = tls::TlsConfig::default();
    let rustls_config = tls_config.load_server_config()?;
    info!("TLS configured (all connections are encrypted)");
    Ok(rustls_config)
}

// ── Admin HTTP server ───────────────────────────────────────────────────

async fn spawn_admin_server(
    config: &ServerConfig,
    engine: &Arc<Engine>,
    metrics: &Arc<cleis_admin::MetricsRegistry>,
    disk_tier: &Option<Arc<cleis_storage::DiskTier>>,
    dispatch_ctx: &Arc<DispatchContext>,
) -> Result<(), Box<dyn std::error::Error>> {
    let node_id_for_admin = config.cluster.node_id;
    let admin_bind = format!("{}:{}", config.server.bind_address, config.server.port);
    let admin_peers: Vec<String> = config.cluster.peer_nodes.clone();

    let engine_ref = engine.clone();
    let engine_shards = engine.clone();
    let engine_keys = engine.clone();
    let engine_idx = engine.clone();
    let engine_snap = engine.clone();
    let metrics_ref = metrics.clone();
    let disk_ref = disk_tier.clone();
    let live_q = dispatch_ctx.live_query.clone();
    let config_for_admin = config.clone();

    let admin_state = Arc::new(cleis_admin::AdminState {
        metrics: metrics_ref,
        memory_stats: Box::new(move || {
            let used = engine_ref.memory_mgr.used();
            let max = engine_ref.memory_mgr.max_memory;
            let txn_buf = engine_ref.memory_mgr.txn_buffer_used();
            let active = engine_ref.txn_mgr.active_count();
            (used, max, txn_buf, active)
        }),
        shard_info: {
            let total_nodes = 1 + admin_peers.len() as u64;
            let local_node_id = node_id_for_admin;
            Box::new(move || {
                engine_shards
                    .shards
                    .iter()
                    .enumerate()
                    .map(|(i, _shard)| {
                        let primary = if total_nodes > 1 {
                            i as u64 % total_nodes
                        } else {
                            local_node_id
                        };
                        let replicas: Vec<u64> =
                            (0..total_nodes).filter(|&n| n != primary).collect();
                        (i as u32, primary, replicas)
                    })
                    .collect()
            })
        },
        node_info: Box::new(move || {
            let mut nodes = vec![(node_id_for_admin, admin_bind.clone(), "Active".to_string())];
            for (i, peer) in admin_peers.iter().enumerate() {
                nodes.push((
                    (i as u64 + 1).max(node_id_for_admin + 1),
                    peer.clone(),
                    "Peer".to_string(),
                ));
            }
            nodes
        }),
        total_keys: Box::new(move || engine_keys.shards.iter().map(|h| h.data.len() as u64).sum()),
        index_info: Box::new(move || {
            engine_idx
                .index_registry
                .list_all_indexes()
                .iter()
                .map(|(collection, idx)| {
                    (
                        idx.name().to_string(),
                        collection.clone(),
                        idx.field_path().to_string(),
                        format!("{:?}", idx.index_type()),
                        idx.estimated_cardinality(),
                    )
                })
                .collect()
        }),
        config_summary: Box::new(move || {
            serde_json::json!({
                "server": {
                    "bind_address": config_for_admin.server.bind_address,
                    "port": config_for_admin.server.port,
                    "grpc_port": config_for_admin.server.grpc_port,
                    "admin_port": config_for_admin.server.admin_port,
                    "max_connections": config_for_admin.server.max_connections,
                    "session_idle_timeout_secs": config_for_admin.server.session_idle_timeout_secs,
                    "worker_threads": config_for_admin.server.worker_threads,
                },
                "engine": {
                    "shard_count": config_for_admin.engine.shard_count,
                    "execution_mode": format!("{:?}", config_for_admin.engine.execution_mode),
                    "max_key_size_bytes": config_for_admin.engine.max_key_size_bytes,
                    "max_value_size_bytes": config_for_admin.engine.max_value_size_bytes,
                    "eviction_policy": format!("{:?}", config_for_admin.engine.eviction_policy),
                },
                "memory": { "max_memory_bytes": config_for_admin.memory.max_memory_bytes },
                "cluster": {
                    "mode": format!("{:?}", config_for_admin.cluster.mode),
                    "node_id": config_for_admin.cluster.node_id,
                },
                "storage": {
                    "tiered_storage": config_for_admin.storage.tiered_storage,
                    "wal_enabled": config_for_admin.storage.wal_enabled,
                    "snapshot_interval_secs": config_for_admin.storage.snapshot_interval_secs,
                },
            })
        }),
        snapshot_trigger: Box::new(move || {
            engine_snap.snapshot_all();
        }),
        client_list: Box::new(std::vec::Vec::new),
        live_query_count: Box::new(move || live_q.len()),
        disk_tier_stats: Box::new(move || {
            disk_ref
                .as_ref()
                .map(|dt| (dt.estimate_key_count(), dt.estimate_disk_bytes()))
        }),
    });

    let admin_tls = if let Some(ref tls_cfg) = config.server.admin_tls {
        let tls = tls::TlsConfig {
            cert_file: tls_cfg.cert_file.clone(),
            key_file: tls_cfg.key_file.clone(),
            ca_file: tls_cfg.ca_file.clone(),
        };
        Some(tls.load_server_config()?)
    } else {
        None
    };

    let _admin_handle =
        cleis_admin::spawn_admin_http(config.server.admin_port, admin_state, admin_tls).await?;
    Ok(())
}

// ── Swarm cluster initialization ────────────────────────────────────────

async fn init_swarm(
    config: &ServerConfig,
    engine: &Arc<Engine>,
    disk_tier: &Option<Arc<cleis_storage::DiskTier>>,
) -> Result<Option<Arc<SwarmController>>, Box<dyn std::error::Error>> {
    if config.cluster.mode != ClusterMode::Swarm {
        return Ok(None);
    }

    let transport_mode = match config.cluster.peer_transport {
        PeerTransportConfig::Auto => cleis_cluster::PeerTransport::Auto,
        PeerTransportConfig::Tcp => cleis_cluster::PeerTransport::Tcp,
        PeerTransportConfig::Quic => cleis_cluster::PeerTransport::Quic,
    };

    let mesh = if config.cluster.swarm_password.is_empty() {
        warn!(
            "Swarm password is empty — peer authentication DISABLED. Set [cluster] swarm_password in config."
        );
        Arc::new(cleis_cluster::PeerMesh::new(
            config.cluster.node_id,
            config.cluster.max_concurrent_syncs,
            config.cluster.max_inbound_syncs,
        ))
    } else {
        info!(
            "Swarm authentication enabled (swarm_name='{}')",
            config.cluster.swarm_name
        );
        Arc::new(cleis_cluster::PeerMesh::new_with_auth(
            config.cluster.node_id,
            config.cluster.max_concurrent_syncs,
            config.cluster.max_inbound_syncs,
            config.cluster.swarm_name.clone(),
            config.cluster.swarm_password.clone(),
        ))
    };

    // Add all peers with TCP (stable default)
    let quic_port = config.server.grpc_port + 2;
    for (idx, peer_str) in config.cluster.peer_nodes.iter().enumerate() {
        let addr: SocketAddr = match peer_str.parse() {
            Ok(a) => a,
            Err(_) => match tokio::net::lookup_host(peer_str).await {
                Ok(mut addrs) => match addrs.next() {
                    Some(a) => a,
                    None => {
                        warn!("Could not resolve peer address: {}", peer_str);
                        continue;
                    }
                },
                Err(e) => {
                    warn!("DNS lookup failed for peer {}: {}", peer_str, e);
                    continue;
                }
            },
        };

        let base_port = config
            .cluster
            .sync_port
            .saturating_sub(config.cluster.node_id as u16);
        let peer_node_id: u64 = if addr.port() >= base_port {
            (addr.port() - base_port) as u64
        } else {
            (idx + 1) as u64
        };

        if peer_node_id == config.cluster.node_id {
            continue;
        }

        mesh.add_peer(peer_node_id, addr, cleis_cluster::ResolvedTransport::Tcp)
            .await;
    }

    let sync_tier = match config.cluster.default_sync {
        config::SyncTier::Async => cleis_cluster::SwarmTier::Async,
        config::SyncTier::Strict => cleis_cluster::SwarmTier::Strict,
        config::SyncTier::Acid => cleis_cluster::SwarmTier::Acid,
    };

    let swarm_config = cleis_cluster::SwarmConfig {
        default_tier: sync_tier,
        lock_timeout: std::time::Duration::from_millis(config.cluster.lock_timeout_ms),
        lock_retry_count: config.cluster.lock_retry_count,
        lock_retry_backoff: std::time::Duration::from_millis(config.cluster.lock_retry_backoff_ms),
        quorum_size: config.cluster.quorum_size,
        response_timeout: std::time::Duration::from_secs(5),
    };

    let mut sc =
        cleis_cluster::SwarmController::new(config.cluster.node_id, mesh.clone(), swarm_config);

    // Register apply_write callback for replicated writes from peers
    {
        let engine_ref = engine.clone();
        let disk_ref = disk_tier.clone();
        sc.set_apply_write(std::sync::Arc::new(
            move |key: String,
                  value: Option<Vec<u8>>,
                  commit_ts: u64,
                  ttl_seconds: Option<u64>,
                  is_delete: bool| {
                let engine = engine_ref.clone();
                let disk = disk_ref.clone();
                tokio::spawn(async move {
                    let parsed_key = cleis_core::Key::parse(&key);
                    if is_delete {
                        if let Err(e) = engine.route(&parsed_key).delete(parsed_key.clone()).await {
                            tracing::warn!("Replication delete failed for {}: {}", key, e);
                        }
                        if let Some(ref dt) = disk
                            && let Err(e) = dt.delete(key.as_bytes())
                        {
                            tracing::warn!("Replication disk delete failed for {}: {}", key, e);
                        }
                    } else if let Some(raw) = value {
                        let ttl = ttl_seconds.map(cleis_core::TtlPolicy::with_ttl_seconds);
                        let ts = cleis_core::HLCTimestamp::from_u64(commit_ts);
                        let val = std::sync::Arc::new(cleis_core::Value::Bytes(
                            bytes::Bytes::from(raw.clone()),
                        ));
                        if let Err(e) = engine
                            .route(&parsed_key)
                            .set_at(parsed_key.clone(), val, ts, ttl)
                            .await
                        {
                            tracing::warn!("Replication set_at failed for {}: {}", key, e);
                        }
                        if let Some(ref dt) = disk {
                            let expires_at_ms = ttl_seconds
                                .map(|s| {
                                    std::time::SystemTime::now()
                                        .duration_since(std::time::UNIX_EPOCH)
                                        .unwrap_or_default()
                                        .as_millis() as u64
                                        + s * 1000
                                })
                                .unwrap_or(0);
                            if let Err(e) = dt.put(key.as_bytes(), &raw, expires_at_ms) {
                                tracing::warn!("Replication disk put failed for {}: {}", key, e);
                            }
                        }
                    }
                });
            },
        ));
    }

    let swarm_controller = Arc::new(sc);

    info!(
        "Swarm mode: node_id={}, transport={:?}, {} peers registered (TCP default)",
        config.cluster.node_id,
        transport_mode,
        mesh.peer_count().await,
    );

    // Spawn sync listener for peer-to-peer replication
    spawn_sync_listener(config, &swarm_controller, &mesh).await?;

    // Background transport probe
    let _reprobe_handle = cleis_cluster::start_periodic_reprobe(
        std::time::Duration::from_secs(10),
        cleis_cluster::DEFAULT_REPROBE_INTERVAL,
        mesh.clone(),
        transport_mode,
        quic_port,
    );
    info!("Transport probing running in background (first probe in 10s, then every 5min)");

    Ok(Some(swarm_controller))
}

async fn spawn_sync_listener(
    config: &ServerConfig,
    swarm_controller: &Arc<SwarmController>,
    mesh: &Arc<cleis_cluster::PeerMesh>,
) -> Result<(), Box<dyn std::error::Error>> {
    let sync_addr: SocketAddr = format!(
        "{}:{}",
        config.cluster.sync_bind_address, config.cluster.sync_port
    )
    .parse()
    .expect("invalid sync bind address");

    let sync_listener = TcpListener::bind(&sync_addr).await?;
    info!("Swarm sync listener on {}", sync_addr);

    let sync_sc = swarm_controller.clone();
    let sync_mesh = mesh.clone();
    tokio::spawn(async move {
        loop {
            match sync_listener.accept().await {
                Ok((mut stream, peer_addr)) => {
                    if let Err(e) = stream.set_nodelay(true) {
                        warn!(
                            "Failed to set TCP_NODELAY for sync stream from {}: {}",
                            peer_addr, e
                        );
                    }
                    let sc = sync_sc.clone();
                    let mesh = sync_mesh.clone();
                    tokio::spawn(async move {
                        let _permit = match mesh.acquire_inbound().await {
                            Ok(p) => p,
                            Err(_) => return,
                        };

                        if !handle_sync_auth(&mut stream, &mesh, peer_addr).await {
                            return;
                        }

                        // Handle sync messages on this connection
                        while let Ok(msg) =
                            cleis_cluster::sync_transport::read_frame(&mut stream).await
                        {
                            let from_node = match &msg {
                                cleis_cluster::SyncMessage::SyncWrite { origin, .. } => *origin,
                                cleis_cluster::SyncMessage::SyncAck { origin, .. } => *origin,
                                cleis_cluster::SyncMessage::LockRequest { holder, .. } => *holder,
                                _ => 0,
                            };
                            if let Some(resp) = sc.on_remote_message(from_node, msg).await
                                && let Err(e) =
                                    cleis_cluster::sync_transport::send_response(&mut stream, &resp)
                                        .await
                            {
                                warn!("Failed to send sync response to {}: {}", peer_addr, e);
                                break;
                            }
                        }
                    });
                }
                Err(e) => {
                    warn!("Sync listener accept error: {}", e);
                }
            }
        }
    });

    Ok(())
}

/// Perform swarm authentication handshake if required. Returns true if auth succeeds
/// (or is not required).
async fn handle_sync_auth(
    stream: &mut tokio::net::TcpStream,
    mesh: &cleis_cluster::PeerMesh,
    peer_addr: SocketAddr,
) -> bool {
    if mesh.swarm_password().is_empty() {
        return true;
    }

    match cleis_cluster::sync_transport::read_frame(stream).await {
        Ok(cleis_cluster::SyncMessage::Authenticate {
            swarm_name,
            password,
        }) => {
            if swarm_name == mesh.swarm_name() && password == mesh.swarm_password() {
                let resp = cleis_cluster::SyncMessage::AuthResponse {
                    success: true,
                    message: "authenticated".into(),
                };
                if let Err(e) = cleis_cluster::sync_transport::send_response(stream, &resp).await {
                    warn!("Failed to send auth response to {}: {}", peer_addr, e);
                    return false;
                }
                info!("Peer {} authenticated to swarm '{}'", peer_addr, swarm_name);
                true
            } else {
                warn!(
                    "Peer {} failed swarm auth (name='{}', expected='{}')",
                    peer_addr,
                    swarm_name,
                    mesh.swarm_name()
                );
                let resp = cleis_cluster::SyncMessage::AuthResponse {
                    success: false,
                    message: "invalid swarm name or password".into(),
                };
                let _ = cleis_cluster::sync_transport::send_response(stream, &resp).await;
                false
            }
        }
        Ok(other) => {
            warn!(
                "Peer {} sent {:?} before authenticating — dropping",
                peer_addr, other
            );
            false
        }
        Err(e) => {
            warn!("Peer {} auth read error: {} — dropping", peer_addr, e);
            false
        }
    }
}

// ── gRPC + Raft ─────────────────────────────────────────────────────────

async fn spawn_grpc_and_raft(
    config: &ServerConfig,
    engine: &Arc<Engine>,
    metrics: &Arc<cleis_admin::MetricsRegistry>,
) -> Result<(), Box<dyn std::error::Error>> {
    let grpc_addr: SocketAddr =
        format!("{}:{}", config.server.bind_address, config.server.grpc_port)
            .parse()
            .expect("invalid gRPC bind address");

    let admin_svc = cleis_admin::proto::admin_v1::admin_server::AdminServer::new(
        grpc_admin::AdminGrpcService::new(engine.clone(), metrics.clone()),
    );

    let (raft_arc, migration_arc): (
        Option<Arc<raft_loop::RaftLoop>>,
        Option<Arc<migration::MigrationController>>,
    ) = if config.cluster.mode == ClusterMode::Raft {
        use std::collections::HashMap;
        let mut peer_addrs = HashMap::new();
        for (idx, peer_str) in config.cluster.peer_nodes.iter().enumerate() {
            let peer_id = cleis_core::NodeId((idx + 1) as u64);
            peer_addrs.insert(peer_id, peer_str.clone());
        }
        let raft_cfg = raft_loop::RaftConfig {
            election_timeout_ms: config.cluster.raft_election_timeout_ms,
            heartbeat_ms: config.cluster.raft_heartbeat_ms,
        };
        let mc = Arc::new(migration::MigrationController::new(engine.clone()));
        let mut rl = raft_loop::RaftLoop::new(
            cleis_core::NodeId(config.cluster.node_id),
            engine.shard_map.load().shard_count(),
            engine.shard_map.clone(),
            peer_addrs,
            raft_cfg,
        );
        rl.set_migration(mc.clone());
        let rl = Arc::new(rl);
        rl.start();
        info!(
            "Raft consensus loop started (node_id={})",
            config.cluster.node_id
        );
        (Some(rl), Some(mc))
    } else {
        (None, None)
    };

    let cluster_svc =
        cleis_admin::proto::cluster_v1::cluster_internal_server::ClusterInternalServer::new(
            grpc_cluster::ClusterGrpcService::new(raft_arc, migration_arc),
        );

    let grpc_server = tonic::transport::Server::builder()
        .add_service(admin_svc)
        .add_service(cluster_svc)
        .serve(grpc_addr);

    info!("Cleis admin/cluster gRPC server listening on {}", grpc_addr);

    tokio::spawn(async move {
        if let Err(e) = grpc_server.await {
            error!("gRPC server error: {}", e);
        }
    });

    Ok(())
}

// ── QUIC ────────────────────────────────────────────────────────────────

fn spawn_quic(
    config: &ServerConfig,
    engine: &Arc<Engine>,
    rustls_config: &Arc<rustls::ServerConfig>,
    swarm_controller: &Option<Arc<SwarmController>>,
    dispatch_ctx: &Arc<DispatchContext>,
) {
    let quic_port = config.server.grpc_port + 2;
    let quic_addr: SocketAddr = format!("{}:{}", config.server.bind_address, quic_port)
        .parse()
        .expect("invalid QUIC bind address");
    let quic_engine = engine.clone();
    let quic_tls = rustls_config.clone();
    let quic_swarm = swarm_controller.clone();
    let quic_dctx = dispatch_ctx.clone();
    let quic_config = quic::QuicConfig {
        bind_addr: quic_addr,
        tls_config: Some(quic_tls),
    };
    tokio::spawn(async move {
        if let Err(e) =
            quic::start_quic_listener(quic_config, quic_engine, quic_swarm, quic_dctx).await
        {
            error!("QUIC server error: {}", e);
        }
    });
}

// ── TCP listeners ───────────────────────────────────────────────────────

async fn bind_tcp(config: &ServerConfig) -> Result<TcpListener, Box<dyn std::error::Error>> {
    let tcp_addr: SocketAddr = format!("{}:{}", config.server.bind_address, config.server.port)
        .parse()
        .expect("invalid bind address");
    let tcp_listener = TcpListener::bind(&tcp_addr).await?;
    info!("Cleis TCP/TLS server listening on {}", tcp_addr);
    Ok(tcp_listener)
}

async fn bind_tcp_plaintext(
    config: &ServerConfig,
) -> Result<Option<TcpListener>, Box<dyn std::error::Error>> {
    if config.server.plaintext_port > 0 {
        let tcp_plaintext_addr: SocketAddr = format!(
            "{}:{}",
            config.server.bind_address, config.server.plaintext_port
        )
        .parse()
        .expect("invalid bind address");
        let listener = TcpListener::bind(&tcp_plaintext_addr).await?;
        info!(
            "Cleis TCP (Plaintext) server listening on {}",
            tcp_plaintext_addr
        );
        Ok(Some(listener))
    } else {
        Ok(None)
    }
}

fn spawn_memory_diagnostics(engine: &Arc<Engine>) {
    let diag_engine = engine.clone();
    tokio::spawn(async move {
        let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));
        loop {
            interval.tick().await;
            diag_engine.memory_mgr.log_diagnostics();
        }
    });
}

// ── Main accept loop ────────────────────────────────────────────────────

#[allow(clippy::too_many_arguments)] // Accept loop needs all server state; this is the central orchestration point
async fn run_accept_loop(
    config: &ServerConfig,
    engine: &Arc<Engine>,
    metrics: &Arc<cleis_admin::MetricsRegistry>,
    swarm_controller: &Option<Arc<SwarmController>>,
    dispatch_ctx: &Arc<DispatchContext>,
    tcp_listener: TcpListener,
    tcp_plaintext_listener: Option<TcpListener>,
    tls_acceptor: TlsAcceptor,
    conn_semaphore: Arc<tokio::sync::Semaphore>,
    tcp_max_frame: u32,
) -> Result<(), Box<dyn std::error::Error>> {
    let max_conns = config.server.max_connections;
    let config_idle_timeout = config.server.session_idle_timeout_secs;
    let config_max_txn = config.server.max_transactions_per_connection;

    tokio::select! {
        result = async {
            loop {
                tokio::select! {
                    accept_res = tcp_listener.accept() => {
                        let (stream, peer_addr) = accept_res?;
                        if let Err(e) = stream.set_nodelay(true) {
                            warn!("Failed to set TCP_NODELAY for client TLS stream from {}: {}", peer_addr, e);
                        }
                        let acceptor = tls_acceptor.clone();
                        let engine = engine.clone();
                        let metrics = metrics.clone();
                        let swarm = swarm_controller.clone();
                        let dctx = dispatch_ctx.clone();
                        let sem = conn_semaphore.clone();
                        metrics.inc_connections();
                        tokio::spawn(async move {
                            let tls_stream = match acceptor.accept(stream).await {
                                Ok(s) => s,
                                Err(e) => {
                                    warn!("TLS handshake failed from {}: {}", peer_addr, e);
                                    metrics.dec_connections();
                                    return;
                                }
                            };
                            // Wait for a connection permit (up to 5s)
                            let _permit = match tokio::time::timeout(
                                std::time::Duration::from_secs(5),
                                sem.acquire_owned(),
                            ).await {
                                Ok(Ok(permit)) => permit,
                                Ok(Err(_)) => {
                                    metrics.dec_connections();
                                    return;
                                }
                                Err(_) => {
                                    warn!("Connection from {} rejected: server at max_connections ({})", peer_addr, max_conns);
                                    let busy_frame = cleis_codec::Frame {
                                        correlation_id: 0,
                                        flags: cleis_codec::FrameFlags::empty(),
                                        code: cleis_codec::ResponseCode::ServerBusy.code(),
                                        txn_id: None,
                                        payload: bytes::Bytes::from_static(b"server at connection limit, try again later"),
                                    };
                                    let buf_stream = tokio::io::BufWriter::with_capacity(4096, tls_stream);
                                    let mut framed = Framed::new(buf_stream, FrameCodec::with_max_payload(tcp_max_frame));
                                    let _ = framed.send(busy_frame).await;
                                    metrics.dec_connections();
                                    return;
                                }
                            };
                            if let Err(e) = connection::handle_connection(tls_stream, peer_addr, engine, swarm.clone(), dctx, config_idle_timeout, config_max_txn, tcp_max_frame).await {
                                warn!("Connection from {} closed with error: {}", peer_addr, e);
                            }
                            drop(_permit);
                            metrics.dec_connections();
                        });
                    }
                    accept_res = async {
                        if let Some(ref listener) = tcp_plaintext_listener {
                            listener.accept().await
                        } else {
                            std::future::pending().await
                        }
                    } => {
                        let (stream, peer_addr) = accept_res?;
                        if let Err(e) = stream.set_nodelay(true) {
                            warn!("Failed to set TCP_NODELAY for client plaintext stream from {}: {}", peer_addr, e);
                        }
                        let engine = engine.clone();
                        let metrics = metrics.clone();
                        let swarm = swarm_controller.clone();
                        let dctx = dispatch_ctx.clone();
                        let sem = conn_semaphore.clone();
                        metrics.inc_connections();
                        tokio::spawn(async move {
                            let _permit = match tokio::time::timeout(
                                std::time::Duration::from_secs(5),
                                sem.acquire_owned(),
                            ).await {
                                Ok(Ok(permit)) => permit,
                                Ok(Err(_)) | Err(_) => {
                                    warn!("Connection from {} rejected: server at max_connections", peer_addr);
                                    metrics.dec_connections();
                                    return;
                                }
                            };
                            if let Err(e) = connection::handle_connection(stream, peer_addr, engine, swarm.clone(), dctx, config_idle_timeout, config_max_txn, tcp_max_frame).await {
                                warn!("Connection from {} closed with error: {}", peer_addr, e);
                            }
                            drop(_permit);
                            metrics.dec_connections();
                        });
                    }
                }
            }
            #[allow(unreachable_code)]
            Ok::<(), Box<dyn std::error::Error>>(())
        } => {
            result?;
        }
        _ = tokio::signal::ctrl_c() => {}
    }

    Ok(())
}
