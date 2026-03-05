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
//! - [`config`] — Server configuration (`cleis.toml`).
//! - [`grpc_admin`] — Admin gRPC service (metrics, cluster management).
//! - [`grpc_cluster`] — Internal cluster gRPC service.
//! - [`auth`] — Authentication and ACL.
//! - [`quic`] — QUIC transport layer.
//! - [`tls`] — TLS configuration and certificate loading.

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
pub mod dispatch;
pub mod grpc_admin;
pub mod grpc_cluster;
pub mod live_query;
pub mod migration;
pub mod protocol;
pub mod quic;
pub mod raft_loop;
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
/// Starts all three listeners (TCP/TLS, gRPC, QUIC) and runs them concurrently.
/// All transports enforce TLS — plaintext connections are never accepted.
pub async fn run(config: ServerConfig) -> Result<(), Box<dyn std::error::Error>> {
    // Resolve engine execution mode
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

    // --- Tiered cold storage (sled) — must be created BEFORE engine ---
    // The engine needs the disk tier reference for the eviction callback,
    // which writes evicted data to cold storage before freeing memory.
    let disk_tier: Option<Arc<cleis_storage::DiskTier>> = if config.storage.tiered_storage {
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
    };

    // --- WAL + snapshot storage backend ---
    let wal_storage: Option<Arc<dyn cleis_storage::StorageBackend>> = if config.storage.wal_enabled
    {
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
    };

    // Build the eviction callback that writes to cold storage before freeing memory
    let on_evict: Option<cleis_engine::EvictFn> = disk_tier.as_ref().map(|dt| {
        let dt = dt.clone();
        Arc::new(move |key: &[u8], value: &[u8], expires_at_ms: u64| {
            if let Err(e) = dt.put(key, value, expires_at_ms) {
                tracing::warn!(error = %e, "eviction cold-storage write failed");
            }
        }) as cleis_engine::EvictFn
    });

    // Build the TTL-expiry callback that deletes expired keys from cold storage
    let on_expire: Option<cleis_engine::ExpireFn> = disk_tier.as_ref().map(|dt| {
        let dt = dt.clone();
        Arc::new(move |key: &[u8]| {
            if let Err(e) = dt.delete(key) {
                tracing::warn!(error = %e, "TTL-expiry cold-storage delete failed");
            }
        }) as cleis_engine::ExpireFn
    });

    // Create the LiveQueryRegistry before the engine so TTL callbacks can reference it
    let live_query_registry = Arc::new(live_query::LiveQueryRegistry::new());

    // Build the TTL-delete callback that notifies LiveQuery subscribers of expirations
    let on_ttl_delete: Option<cleis_engine::TtlDeleteFn> = {
        let lq = live_query_registry.clone();
        Some(
            Arc::new(move |key: &cleis_core::Key, ts: cleis_core::HLCTimestamp| {
                if lq.is_empty() {
                    return; // Fast path: skip if no active subscriptions
                }
                let key_str = key.to_string();
                let collection = key_str.split(':').next().unwrap_or(&key_str).to_string();
                let event = live_query::WriteEvent {
                    collection,
                    key: key.clone(),
                    value: None, // TTL expiry is a deletion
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
        storage: wal_storage.clone(),
        snapshot_interval: std::time::Duration::from_secs(config.storage.snapshot_interval_secs),
    });

    let engine = Arc::new(engine);
    let metrics = Arc::new(cleis_admin::MetricsRegistry::new());

    // --- Auth (ACL) ---
    let acl = Arc::new(auth::AclManager::new(&auth::AuthConfig::default()));

    // --- Dispatch context (shared by all CleisBin connections) ---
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

    // --- Admin HTTP server (health + metrics + dashboard on admin port) ---
    let node_id_for_admin = config.cluster.node_id;
    let admin_bind = format!("{}:{}", config.server.bind_address, config.server.port);
    let admin_peers: Vec<String> = config.cluster.peer_nodes.clone();
    {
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
                let total_nodes = 1 + admin_peers.len() as u64; // local node + peers
                let local_node_id = node_id_for_admin;
                Box::new(move || {
                    engine_shards
                        .shards
                        .iter()
                        .enumerate()
                        .map(|(i, _shard)| {
                            // Round-robin shard distribution across cluster nodes
                            let primary = if total_nodes > 1 {
                                i as u64 % total_nodes
                            } else {
                                local_node_id
                            };
                            // In ACID mode, all other nodes are replicas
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
            total_keys: Box::new(move || {
                engine_keys.shards.iter().map(|h| h.data.len() as u64).sum()
            }),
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
            client_list: Box::new(std::vec::Vec::new), // Populated by connection tracker
            live_query_count: Box::new(move || live_q.len()),
            disk_tier_stats: Box::new(move || {
                disk_ref
                    .as_ref()
                    .map(|dt| (dt.estimate_key_count(), dt.estimate_disk_bytes()))
            }),
        });
        let admin_port = config.server.admin_port;

        // Load admin TLS config if specified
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
            cleis_admin::spawn_admin_http(admin_port, admin_state, admin_tls).await?;
    }

    // --- TLS configuration (mandatory, shared by TCP and QUIC) ---
    let tls_config = tls::TlsConfig::default();
    let rustls_config = tls_config.load_server_config()?;
    let tls_acceptor = TlsAcceptor::from(rustls_config.clone());
    info!("TLS configured (all connections are encrypted)");

    // --- Swarm initialization (transport probing + peer mesh) ---
    let mut swarm_controller: Option<Arc<SwarmController>> = None;
    if config.cluster.mode == ClusterMode::Swarm {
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

        // Add all peers immediately with TCP (stable default).
        // DNS resolution is synchronous here but instant on Docker networks.
        let quic_port = config.server.grpc_port + 2; // 6383 by default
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

            // Derive peer node_id from port offset.
            // Base port = our sync_port minus our node_id (e.g. 6390-0=6390, 6391-1=6390)
            // Then peer_id = peer_port - base_port (e.g. 6391-6390=1, 6392-6390=2)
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

            // Add with TCP default — background probe may upgrade to QUIC later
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
            lock_retry_backoff: std::time::Duration::from_millis(
                config.cluster.lock_retry_backoff_ms,
            ),
            quorum_size: config.cluster.quorum_size,
            response_timeout: std::time::Duration::from_secs(5),
        };

        let mut sc =
            cleis_cluster::SwarmController::new(config.cluster.node_id, mesh.clone(), swarm_config);

        // Register the apply_write callback so replicated writes from peers
        // are actually applied to the local engine AND cold storage.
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
                    // Callback is sync Fn but engine writes are async — fire and forget
                    tokio::spawn(async move {
                        let parsed_key = cleis_core::Key::parse(&key);
                        if is_delete {
                            // Delete from engine
                            if let Err(e) =
                                engine.route(&parsed_key).delete(parsed_key.clone()).await
                            {
                                tracing::warn!("Replication delete failed for {}: {}", key, e);
                            }
                            // Delete from disk tier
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
                            // Write to engine at the specific commit timestamp
                            if let Err(e) = engine
                                .route(&parsed_key)
                                .set_at(parsed_key.clone(), val, ts, ttl)
                                .await
                            {
                                tracing::warn!("Replication set_at failed for {}: {}", key, e);
                            }
                            // Write-through to disk tier
                            if let Some(ref dt) = disk {
                                let expires_at_ms = ttl_seconds
                                    .map(|s| {
                                        std::time::SystemTime::now()
                                            .duration_since(std::time::UNIX_EPOCH)
                                            .unwrap_or_default()
                                            .as_millis()
                                            as u64
                                            + s * 1000
                                    })
                                    .unwrap_or(0);
                                if let Err(e) = dt.put(key.as_bytes(), &raw, expires_at_ms) {
                                    tracing::warn!(
                                        "Replication disk put failed for {}: {}",
                                        key,
                                        e
                                    );
                                }
                            }
                        }
                    });
                },
            ));
        }

        swarm_controller = Some(Arc::new(sc));

        info!(
            "Swarm mode: node_id={}, transport={:?}, {} peers registered (TCP default)",
            config.cluster.node_id,
            transport_mode,
            mesh.peer_count().await,
        );

        // --- Sync listener on sync_port (6390) for peer-to-peer replication ---
        // Bind on dual-stack [::] to accept both IPv4 and IPv6 peer connections
        // (Docker DNS may resolve peer hostnames to IPv6 addresses)
        let sync_addr: SocketAddr = format!(
            "{}:{}",
            config.cluster.sync_bind_address, config.cluster.sync_port
        )
        .parse()
        .expect("invalid sync bind address");

        let sync_listener = TcpListener::bind(&sync_addr).await?;
        info!("Swarm sync listener on {}", sync_addr);

        let sync_sc = swarm_controller.clone().unwrap();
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
                            // Acquire inbound semaphore
                            let _permit = match mesh.acquire_inbound().await {
                                Ok(p) => p,
                                Err(_) => return,
                            };

                            // --- Swarm authentication gate ---
                            let auth_required = !mesh.swarm_password().is_empty();
                            if auth_required {
                                match cleis_cluster::sync_transport::read_frame(&mut stream).await {
                                    Ok(cleis_cluster::SyncMessage::Authenticate {
                                        swarm_name,
                                        password,
                                    }) => {
                                        if swarm_name == mesh.swarm_name()
                                            && password == mesh.swarm_password()
                                        {
                                            let resp = cleis_cluster::SyncMessage::AuthResponse {
                                                success: true,
                                                message: "authenticated".into(),
                                            };
                                            if let Err(e) =
                                                cleis_cluster::sync_transport::send_response(
                                                    &mut stream,
                                                    &resp,
                                                )
                                                .await
                                            {
                                                warn!(
                                                    "Failed to send auth response to {}: {}",
                                                    peer_addr, e
                                                );
                                                return;
                                            }
                                            info!(
                                                "Peer {} authenticated to swarm '{}'",
                                                peer_addr, swarm_name
                                            );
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
                                            let _ = cleis_cluster::sync_transport::send_response(
                                                &mut stream,
                                                &resp,
                                            )
                                            .await;
                                            return; // Drop connection
                                        }
                                    }
                                    Ok(other) => {
                                        warn!(
                                            "Peer {} sent {:?} before authenticating — dropping",
                                            peer_addr, other
                                        );
                                        return;
                                    }
                                    Err(e) => {
                                        warn!(
                                            "Peer {} auth read error: {} — dropping",
                                            peer_addr, e
                                        );
                                        return;
                                    }
                                }
                            }

                            // Handle sync messages on this connection
                            while let Ok(msg) =
                                cleis_cluster::sync_transport::read_frame(&mut stream).await
                            {
                                // Derive sender node_id from the message when possible
                                let from_node = match &msg {
                                    cleis_cluster::SyncMessage::SyncWrite { origin, .. } => *origin,
                                    cleis_cluster::SyncMessage::SyncAck { origin, .. } => *origin,
                                    cleis_cluster::SyncMessage::LockRequest { holder, .. } => {
                                        *holder
                                    }
                                    _ => 0,
                                };
                                if let Some(resp) = sc.on_remote_message(from_node, msg).await
                                    && let Err(e) = cleis_cluster::sync_transport::send_response(
                                        &mut stream,
                                        &resp,
                                    )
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

        // Background probe: only runs in Auto mode, updates transport if QUIC is faster
        let _reprobe_handle = cleis_cluster::start_periodic_reprobe(
            std::time::Duration::from_secs(10), // first probe 10s after startup
            cleis_cluster::DEFAULT_REPROBE_INTERVAL, // then every 5 minutes
            mesh.clone(),
            transport_mode,
            quic_port,
        );
        info!("Transport probing running in background (first probe in 10s, then every 5min)");
    }

    // --- TCP/TLS (CleisBin) listener ---
    let tcp_addr: SocketAddr = format!("{}:{}", config.server.bind_address, config.server.port)
        .parse()
        .expect("invalid bind address");
    let tcp_listener = TcpListener::bind(&tcp_addr).await?;
    info!("Cleis TCP/TLS server listening on {}", tcp_addr);

    // --- gRPC server (admin + cluster only, no data-path gRPC) ---
    let grpc_addr: SocketAddr =
        format!("{}:{}", config.server.bind_address, config.server.grpc_port)
            .parse()
            .expect("invalid gRPC bind address");

    let admin_svc = cleis_admin::proto::admin_v1::admin_server::AdminServer::new(
        grpc_admin::AdminGrpcService::new(engine.clone(), metrics.clone()),
    );
    // --- Raft loop + migration (if Raft mode) ---
    let (raft_arc, migration_arc): (
        Option<Arc<raft_loop::RaftLoop>>,
        Option<Arc<migration::MigrationController>>,
    ) = if config.cluster.mode == ClusterMode::Raft {
        use std::collections::HashMap;
        // Build peer address map from config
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

    // --- QUIC server (uses same TLS config) ---
    let quic_port = config.server.grpc_port + 2; // 6383 by default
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

    // --- TCP (Plaintext) listener ---
    let tcp_plaintext_addr: SocketAddr = format!(
        "{}:{}",
        config.server.bind_address, config.server.plaintext_port
    )
    .parse()
    .expect("invalid bind address");
    let tcp_plaintext_listener = if config.server.plaintext_port > 0 {
        let listener = TcpListener::bind(&tcp_plaintext_addr).await?;
        info!(
            "Cleis TCP (Plaintext) server listening on {}",
            tcp_plaintext_addr
        );
        Some(listener)
    } else {
        None
    };

    // --- Connection semaphore for backpressure ---
    // Connections are TCP-accepted (so client connects successfully), but
    // processing is gated by a semaphore. If all permits are in use, the
    // connection waits up to 5s for a free slot, then gets ServerBusy.
    let max_conns = config.server.max_connections;
    let conn_semaphore = Arc::new(tokio::sync::Semaphore::new(max_conns));
    info!("Connection limit: {} concurrent connections", max_conns);

    let tcp_max_frame = config.engine.max_value_size_bytes as u32 + 1024; // value + msgpack overhead
    // Run TCP accept loop and gRPC server concurrently
    let tcp_engine = engine.clone();
    let tcp_metrics = metrics.clone();
    let tcp_swarm = swarm_controller.clone();
    let config_idle_timeout = config.server.session_idle_timeout_secs;
    let config_max_txn = config.server.max_transactions_per_connection;
    let config_idle_timeout_pt = config.server.session_idle_timeout_secs;
    let config_max_txn_pt = config.server.max_transactions_per_connection;

    // --- Periodic memory diagnostics (every 5s) ---
    {
        let diag_engine = engine.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(5));
            loop {
                interval.tick().await;
                diag_engine.memory_mgr.log_diagnostics();
            }
        });
    }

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
                        let engine = tcp_engine.clone();
                        let metrics = tcp_metrics.clone();
                        let swarm = tcp_swarm.clone();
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
                                    // Semaphore closed — shutting down
                                    metrics.dec_connections();
                                    return;
                                }
                                Err(_) => {
                                    // Timeout: server is at capacity
                                    warn!("Connection from {} rejected: server at max_connections ({})", peer_addr, max_conns);
                                    // Send a ServerBusy frame before closing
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
                            let idle_secs = config_idle_timeout;
                            let max_txn = config_max_txn;
                            if let Err(e) = handle_connection(tls_stream, peer_addr, engine, swarm.clone(), dctx, idle_secs, max_txn, tcp_max_frame).await {
                                warn!("Connection from {} closed with error: {}", peer_addr, e);
                            }
                            drop(_permit); // Explicit: release semaphore permit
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
                        let engine = tcp_engine.clone();
                        let metrics = tcp_metrics.clone();
                        let swarm = tcp_swarm.clone();
                        let dctx = dispatch_ctx.clone();
                        let sem = conn_semaphore.clone();
                        metrics.inc_connections();
                        tokio::spawn(async move {
                            // Wait for a connection permit (up to 5s)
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
                            let idle_secs = config_idle_timeout_pt;
                            let max_txn = config_max_txn_pt;
                            if let Err(e) = handle_connection(stream, peer_addr, engine, swarm.clone(), dctx, idle_secs, max_txn, tcp_max_frame).await {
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
        result = grpc_server => {
            if let Err(e) = result {
                error!("gRPC server error: {}", e);
            }
        }
        _ = tokio::signal::ctrl_c() => {
            tracing::info!("Received shutdown signal, flushing data to disk...");
        }
    }

    // --- Graceful shutdown: WAL flush + snapshot ---
    engine.snapshot_all();
    engine.flush_wal();

    // --- Graceful shutdown: flush all live keys to cold storage ---
    if let Some(ref dt) = disk_tier {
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

    Ok(())
}

/// Handle a single CleisBin connection (TLS or plaintext).
///
/// Reads frames from the stream, dispatches each to the engine,
/// and sends back the response. Auto-aborts any active transaction
/// when the connection closes.
#[allow(clippy::too_many_arguments)]
async fn handle_connection<S>(
    stream: S,
    peer_addr: SocketAddr,
    engine: Arc<Engine>,
    swarm: Option<Arc<SwarmController>>,
    dispatch_ctx: Arc<DispatchContext>,
    idle_timeout_secs: u64,
    max_transactions: u64,
    max_frame_size: u32,
) -> Result<(), Box<dyn std::error::Error>>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + std::marker::Unpin,
{
    use futures::StreamExt;

    info!("New connection from {}", peer_addr);
    let buf_stream = tokio::io::BufWriter::with_capacity(8192, stream);
    let mut framed = Framed::new(buf_stream, FrameCodec::with_max_payload(max_frame_size));
    let mut session = Session::new();
    session.max_transactions = max_transactions;

    let idle_duration = if idle_timeout_secs > 0 {
        std::time::Duration::from_secs(idle_timeout_secs)
    } else {
        std::time::Duration::from_secs(u64::MAX) // effectively disabled
    };

    loop {
        // If we have an active subscription, select between client frames and subscription events
        if let Some(ref mut sub_rx) = session.subscription_rx {
            tokio::select! {
                result = tokio::time::timeout(idle_duration, framed.next()) => {
                    let frame_result = match result {
                        Ok(Some(r)) => r,
                        Ok(None) => break, // stream ended
                        Err(_) => {
                            warn!(
                                "Idle timeout ({}s) reached for {}",
                                idle_timeout_secs, peer_addr
                            );
                            break;
                        }
                    };

                    let frame = match frame_result {
                        Ok(f) => f,
                        Err(e) => {
                            if e.to_string().contains("I/O error") {
                                tracing::debug!("Connection from {} closed: {}", peer_addr, e);
                            } else {
                                warn!("Decode error from {}: {}", peer_addr, e);
                            }
                            break;
                        }
                    };

                    let was_in_txn = session.active_txn.is_some();
                    let response =
                        dispatch::dispatch(&engine, frame, &mut session, swarm.clone(), &dispatch_ctx).await;
                    let is_in_txn = session.active_txn.is_some();

                    if was_in_txn && !is_in_txn {
                        session.txn_count += 1;
                    }

                    framed.send(response).await?;

                    if max_transactions > 0 && session.txn_count >= max_transactions {
                        warn!(
                            "Per-connection txn limit ({}) reached for {}",
                            max_transactions, peer_addr
                        );
                        break;
                    }
                }
                event = sub_rx.recv() => {
                    match event {
                        Some(write_event) => {
                            // Serialize the write event and push it as a STREAM frame
                            #[derive(serde::Serialize)]
                            struct StreamEvent {
                                event_type: String,
                                key: String,
                                commit_ts: u64,
                            }
                            let se = StreamEvent {
                                event_type: if write_event.value.is_none() { "DELETE".to_string() } else { "INSERT".to_string() },
                                key: write_event.key.to_string(),
                                commit_ts: write_event.commit_ts,
                            };
                            let event_payload = rmp_serde::to_vec_named(&se).unwrap_or_default();
                            let stream_frame = cleis_codec::Frame {
                                correlation_id: 0, // unsolicited push
                                flags: cleis_codec::FrameFlags::STREAM,
                                code: cleis_codec::ResponseCode::Ok.code(),
                                txn_id: None,
                                payload: bytes::Bytes::from(event_payload),
                            };
                            if framed.send(stream_frame).await.is_err() {
                                break; // Client disconnected
                            }
                        }
                        None => {
                            // Subscription channel closed
                            session.subscription_rx = None;
                            session.subscription_id = None;
                        }
                    }
                }
            }
        } else {
            // No active subscription — standard request-response loop
            let result = tokio::time::timeout(idle_duration, framed.next()).await;

            let frame_result = match result {
                Ok(Some(r)) => r,
                Ok(None) => break, // stream ended
                Err(_) => {
                    warn!(
                        "Idle timeout ({}s) reached for {}",
                        idle_timeout_secs, peer_addr
                    );
                    break;
                }
            };

            let frame = match frame_result {
                Ok(f) => f,
                Err(e) => {
                    if e.to_string().contains("I/O error") {
                        tracing::debug!("Connection from {} closed: {}", peer_addr, e);
                    } else {
                        warn!("Decode error from {}: {}", peer_addr, e);
                    }
                    break;
                }
            };

            let was_in_txn = session.active_txn.is_some();
            let response =
                dispatch::dispatch(&engine, frame, &mut session, swarm.clone(), &dispatch_ctx)
                    .await;
            let is_in_txn = session.active_txn.is_some();

            if was_in_txn && !is_in_txn {
                session.txn_count += 1;
            }

            framed.send(response).await?;

            if max_transactions > 0 && session.txn_count >= max_transactions {
                warn!(
                    "Per-connection txn limit ({}) reached for {}",
                    max_transactions, peer_addr
                );
                break;
            }
        }
    }

    // Unregister any active subscription
    if let Some(sub_id) = session.subscription_id.take() {
        dispatch_ctx.live_query.unregister(sub_id);
    }

    // Auto-abort any active transaction on disconnect
    if let Some(txn_id) = session.active_txn.take() {
        warn!(
            "Auto-aborting transaction {:?} on disconnect from {}",
            txn_id, peer_addr
        );
        let _ = engine.txn_mgr.abort(txn_id);
    }

    info!("Connection from {} closed", peer_addr);
    Ok(())
}
