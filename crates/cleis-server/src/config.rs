//! Server configuration types (deserialized from TOML).
//!
//! See `config/cleis.toml.example` for the full configuration reference.

use serde::Deserialize;

#[derive(Deserialize, Clone)]
pub struct ServerConfig {
    #[serde(default = "default_server")]
    pub server: ServerSection,
    #[serde(default)]
    pub engine: EngineSection,
    #[serde(default)]
    pub memory: MemorySection,
    #[serde(default)]
    pub cluster: ClusterSection,
    #[serde(default)]
    pub logging: LoggingSection,
    #[serde(default)]
    pub storage: StorageSection,
}

/// Tiered storage configuration.
#[derive(Deserialize, Clone)]
pub struct StorageSection {
    /// Enable disk-backed cold storage tier (default: true).
    #[serde(default = "default_true")]
    pub tiered_storage: bool,
    /// Directory for cold storage (RocksDB data).
    #[serde(default = "default_data_dir")]
    pub data_dir: String,
    /// Maximum disk usage in bytes (0 = unlimited).
    #[serde(default)]
    pub max_disk_bytes: u64,
    /// Enable Write-Ahead Log for crash recovery (default: true).
    #[serde(default = "default_true")]
    pub wal_enabled: bool,
    /// Interval between periodic snapshots in seconds (default: 300 = 5 minutes).
    #[serde(default = "default_snapshot_interval")]
    pub snapshot_interval_secs: u64,
}

impl Default for StorageSection {
    fn default() -> Self {
        StorageSection {
            tiered_storage: true,
            data_dir: default_data_dir(),
            max_disk_bytes: 0,
            wal_enabled: true,
            snapshot_interval_secs: 300,
        }
    }
}

fn default_true() -> bool {
    true
}
fn default_data_dir() -> String {
    "/data/cleis/cold".to_string()
}
fn default_snapshot_interval() -> u64 {
    300
}

impl Default for ServerConfig {
    fn default() -> Self {
        ServerConfig {
            server: default_server(),
            engine: EngineSection::default(),
            memory: MemorySection::default(),
            cluster: ClusterSection::default(),
            logging: LoggingSection::default(),
            storage: StorageSection::default(),
        }
    }
}

fn default_server() -> ServerSection {
    ServerSection {
        bind_address: "0.0.0.0".to_string(),
        port: 6380,
        plaintext_port: 0,
        grpc_port: 6381,
        admin_port: 6382,
        max_connections: 10000,
        session_idle_timeout_secs: 300,
        max_transactions_per_connection: 0,
        worker_threads: 0,
        admin_tls: None,
    }
}

#[derive(Deserialize, Clone)]
pub struct ServerSection {
    #[serde(default = "default_bind")]
    pub bind_address: String,
    #[serde(default = "default_port")]
    pub port: u16,
    #[serde(default = "default_plaintext_port")]
    pub plaintext_port: u16,
    #[serde(default = "default_grpc_port")]
    pub grpc_port: u16,
    #[serde(default = "default_admin_port")]
    pub admin_port: u16,
    #[serde(default = "default_max_conn")]
    pub max_connections: usize,
    /// Idle timeout in seconds. Connections with no activity for this long are closed.
    /// Set to 0 to disable idle timeout.
    #[serde(default = "default_idle_timeout")]
    pub session_idle_timeout_secs: u64,
    /// Maximum number of transactions a single connection can execute before being closed.
    /// Set to 0 for unlimited.
    #[serde(default = "default_max_txn_per_conn")]
    pub max_transactions_per_connection: u64,
    /// Number of tokio worker threads. 0 = auto-detect (capped for containers).
    #[serde(default)]
    pub worker_threads: usize,
    /// Optional TLS configuration for the admin HTTP server.
    /// When absent, admin HTTP uses plaintext.
    #[serde(default)]
    pub admin_tls: Option<AdminTlsConfig>,
}

/// TLS configuration for the admin HTTP server.
///
/// When present in the `[server]` section, the admin HTTP server
/// binds with TLS using the specified certificate/key. If not
/// specified, the admin server runs in plaintext (default).
#[derive(Deserialize, Clone, Debug)]
pub struct AdminTlsConfig {
    /// Path to the PEM-encoded TLS certificate.
    pub cert_file: String,
    /// Path to the PEM-encoded TLS private key.
    pub key_file: String,
    /// Optional CA file for mutual TLS.
    #[serde(default)]
    pub ca_file: String,
}

fn default_bind() -> String {
    "0.0.0.0".to_string()
}
fn default_port() -> u16 {
    6380
}
fn default_plaintext_port() -> u16 {
    0 // Disabled by default — TLS is mandatory
}
fn default_grpc_port() -> u16 {
    6381
}
fn default_admin_port() -> u16 {
    6382
}
fn default_max_conn() -> usize {
    10000
}
fn default_idle_timeout() -> u64 {
    300 // 5 minutes
}
fn default_max_txn_per_conn() -> u64 {
    0
}

#[derive(Deserialize, Clone, Debug, PartialEq, Default)]
#[serde(rename_all = "lowercase")]
pub enum EngineMode {
    /// Auto-detect: use Inline on ≤2 cores, Channeled on 3+.
    #[default]
    Auto,
    /// Inline: process GET and SET directly on the connection task.
    /// Best for single-core or low-core deployments (no context switches).
    Inline,
    /// Channeled: GET is inline, SET goes through mpsc channel to shard task.
    /// Best for multi-core (avoids DashMap write contention).
    Channeled,
}

impl EngineMode {
    /// Resolve Auto to a concrete mode based on available CPUs.
    pub fn resolve(&self) -> EngineMode {
        match self {
            EngineMode::Auto => {
                let cpus = std::thread::available_parallelism()
                    .map(|n| n.get())
                    .unwrap_or(1);
                if cpus <= 2 {
                    EngineMode::Inline
                } else {
                    EngineMode::Channeled
                }
            }
            other => other.clone(),
        }
    }

    /// Whether writes should bypass the channel (inline to DashMap).
    pub fn inline_writes(&self) -> bool {
        matches!(self, EngineMode::Inline)
    }
}

#[derive(Deserialize, Clone)]
pub struct EngineSection {
    #[serde(default = "default_shard_count")]
    pub shard_count: u16,
    #[serde(default = "default_channel_cap")]
    pub shard_channel_capacity: usize,
    #[serde(default)]
    pub execution_mode: EngineMode,
    /// Maximum key size in bytes (default: 1024 = 1 KB).
    #[serde(default = "default_max_key_size")]
    pub max_key_size_bytes: usize,
    /// Maximum value size in bytes (default: 67108864 = 64 MB).
    #[serde(default = "default_max_value_size")]
    pub max_value_size_bytes: usize,
    /// Default TTL in seconds applied to keys that have no explicit TTL.
    /// 0 = no default TTL (keys live until explicitly deleted or evicted).
    #[serde(default)]
    pub default_ttl_seconds: u64,
    /// Eviction policy when memory limit is reached.
    /// Options: noeviction, volatile-ttl, allkeys-lru, allkeys-lfu.
    #[serde(default)]
    pub eviction_policy: EvictionPolicyConfig,
    /// Number of random keys to sample when evaluating LRU/LFU eviction (default: 5).
    #[serde(default = "default_eviction_sample_size")]
    pub eviction_sample_size: usize,
}

/// Eviction policy configuration (matches Redis naming conventions).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum EvictionPolicyConfig {
    /// Evict least-recently-used keys (approximated via random sampling).
    #[default]
    #[serde(alias = "allkeys-lru")]
    AllKeysLru,
    /// Do not evict. Return error when memory is full.
    #[serde(alias = "noeviction")]
    NoEviction,
    /// Evict keys with TTL set, starting with nearest expiry.
    #[serde(alias = "volatile-ttl")]
    VolatileTtl,
    /// Evict least-frequently-used keys (approximated via random sampling).
    #[serde(alias = "allkeys-lfu")]
    AllKeysLfu,
}

impl Default for EngineSection {
    fn default() -> Self {
        EngineSection {
            shard_count: 64,
            shard_channel_capacity: 4096,
            execution_mode: EngineMode::Auto,
            max_key_size_bytes: 1024,
            max_value_size_bytes: 1024 * 1024,
            default_ttl_seconds: 0,
            eviction_policy: EvictionPolicyConfig::AllKeysLru,
            eviction_sample_size: 5,
        }
    }
}

fn default_shard_count() -> u16 {
    64
}
fn default_channel_cap() -> usize {
    4096
}
fn default_max_key_size() -> usize {
    1024
}
fn default_max_value_size() -> usize {
    1024 * 1024 // 1 MB — each connection's FrameCodec read buffer scales to this
}
fn default_eviction_sample_size() -> usize {
    5
}

#[derive(Deserialize, Clone, Default)]
pub struct MemorySection {
    #[serde(default)]
    pub max_memory_bytes: u64,
}

#[derive(Deserialize, Clone)]
pub struct ClusterSection {
    #[serde(default)]
    pub node_id: u64,
    #[serde(default)]
    pub mode: ClusterMode,
    #[serde(default)]
    pub default_sync: SyncTier,
    #[serde(default)]
    pub peer_nodes: Vec<String>,
    /// Bind address for the swarm sync listener (default: [::] for dual-stack IPv4+IPv6).
    #[serde(default = "default_sync_bind_address")]
    pub sync_bind_address: String,
    #[serde(default = "default_sync_port")]
    pub sync_port: u16,
    #[serde(default = "default_lock_timeout")]
    pub lock_timeout_ms: u64,
    #[serde(default = "default_lock_retry_count")]
    pub lock_retry_count: u32,
    #[serde(default = "default_lock_retry_backoff")]
    pub lock_retry_backoff_ms: u64,
    #[serde(default)]
    pub quorum_size: usize,
    #[serde(default = "default_max_syncs")]
    pub max_concurrent_syncs: usize,
    #[serde(default = "default_max_syncs")]
    pub max_inbound_syncs: usize,
    #[serde(default = "default_snapshot_batch")]
    pub snapshot_batch_size: usize,
    /// Transport selection for peer connections: auto, tcp, or quic.
    #[serde(default)]
    pub peer_transport: PeerTransportConfig,
    /// Swarm name — all nodes in the swarm must share the same name.
    /// Used together with `swarm_password` to authenticate peer connections.
    #[serde(default = "default_swarm_name")]
    pub swarm_name: String,
    /// Swarm password — all nodes in the swarm must share the same password.
    /// If empty, swarm authentication is disabled (NOT recommended for production).
    #[serde(default)]
    pub swarm_password: String,
    /// Raft election timeout in milliseconds (default: 250). Each node randomizes
    /// within [election_timeout, 2 * election_timeout] to prevent split votes.
    #[serde(default = "default_raft_election_timeout")]
    pub raft_election_timeout_ms: u64,
    /// Raft leader heartbeat interval in milliseconds (default: 50).
    /// Must be significantly less than election_timeout.
    #[serde(default = "default_raft_heartbeat")]
    pub raft_heartbeat_ms: u64,
}

impl Default for ClusterSection {
    fn default() -> Self {
        ClusterSection {
            node_id: 0,
            mode: ClusterMode::Single,
            default_sync: SyncTier::Async,
            peer_nodes: vec![],
            sync_bind_address: "0.0.0.0".to_string(),
            sync_port: 6390,
            lock_timeout_ms: 500,
            lock_retry_count: 3,
            lock_retry_backoff_ms: 50,
            quorum_size: 0,
            max_concurrent_syncs: 256,
            max_inbound_syncs: 256,
            snapshot_batch_size: 1000,
            peer_transport: PeerTransportConfig::Auto,
            swarm_name: "cleis-swarm".to_string(),
            swarm_password: String::new(),
            raft_election_timeout_ms: 250,
            raft_heartbeat_ms: 50,
        }
    }
}

fn default_sync_bind_address() -> String {
    "0.0.0.0".to_string()
}
fn default_sync_port() -> u16 {
    6390
}
fn default_lock_timeout() -> u64 {
    500
}
fn default_lock_retry_count() -> u32 {
    3
}
fn default_lock_retry_backoff() -> u64 {
    50
}
fn default_max_syncs() -> usize {
    256
}
fn default_snapshot_batch() -> usize {
    1000
}
fn default_swarm_name() -> String {
    "cleis-swarm".to_string()
}
fn default_raft_election_timeout() -> u64 {
    250
}
fn default_raft_heartbeat() -> u64 {
    50
}

/// Cluster operating mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
#[derive(Default)]
pub enum ClusterMode {
    /// Standalone node (no replication).
    #[default]
    Single,
    /// Multi-master swarm with configurable consistency.
    Swarm,
    /// Raft-based consensus cluster for metadata replication.
    Raft,
}

/// Sync consistency tier for swarm mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
#[derive(Default)]
pub enum SyncTier {
    /// Fire-and-forget LWW. Fastest, eventual consistency.
    #[default]
    Async,
    /// Per-key distributed lock. Linearizable single-key.
    Strict,
    /// Full 2PC. ACID multi-key transactions.
    Acid,
}

/// Transport selection for peer-to-peer connections.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
#[derive(Default)]
pub enum PeerTransportConfig {
    /// Auto-detect: probe both TCP and QUIC, pick the fastest.
    #[default]
    Auto,
    /// Force TCP (with TLS) for all peer connections.
    Tcp,
    /// Force QUIC for all peer connections.
    Quic,
}

#[derive(Deserialize, Clone)]
pub struct LoggingSection {
    #[serde(default = "default_log_level")]
    pub level: String,
}

impl Default for LoggingSection {
    fn default() -> Self {
        LoggingSection {
            level: "info".to_string(),
        }
    }
}

fn default_log_level() -> String {
    "info".to_string()
}

impl ServerConfig {
    /// Load config from a TOML file, falling back to defaults.
    ///
    /// Logs warnings when the file cannot be read or parsed, so operators
    /// are aware they're running with default configuration.
    pub fn load(path: Option<&str>) -> Self {
        let Some(p) = path else {
            return ServerConfig::default();
        };
        let contents = match std::fs::read_to_string(p) {
            Ok(c) => c,
            Err(e) => {
                eprintln!(
                    "WARNING: could not read config file '{}': {}, using defaults",
                    p, e
                );
                return ServerConfig::default();
            }
        };
        match toml::from_str(&contents) {
            Ok(config) => config,
            Err(e) => {
                eprintln!(
                    "WARNING: could not parse config file '{}': {}, using defaults",
                    p, e
                );
                ServerConfig::default()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_server_config_defaults() {
        let cfg = ServerConfig::default();
        assert_eq!(cfg.server.port, 6380);
        assert_eq!(cfg.server.plaintext_port, 0);
        assert_eq!(cfg.server.grpc_port, 6381);
        assert_eq!(cfg.server.admin_port, 6382);
        assert_eq!(cfg.server.bind_address, "0.0.0.0");
        assert_eq!(cfg.server.max_connections, 10000);
    }

    #[test]
    fn test_engine_section_defaults() {
        let cfg = EngineSection::default();
        assert_eq!(cfg.shard_count, 64);
        assert_eq!(cfg.shard_channel_capacity, 4096);
    }

    #[test]
    fn test_memory_section_defaults() {
        let cfg = MemorySection::default();
        assert_eq!(cfg.max_memory_bytes, 0);
    }

    #[test]
    fn test_cluster_section_defaults() {
        let cfg = ClusterSection::default();
        assert_eq!(cfg.node_id, 0);
        assert_eq!(cfg.mode, ClusterMode::Single);
        assert_eq!(cfg.default_sync, SyncTier::Async);
        assert!(cfg.peer_nodes.is_empty());
        assert_eq!(cfg.sync_port, 6390);
        assert_eq!(cfg.lock_timeout_ms, 500);
    }

    #[test]
    fn test_cluster_mode_default() {
        assert_eq!(ClusterMode::default(), ClusterMode::Single);
    }

    #[test]
    fn test_sync_tier_default() {
        assert_eq!(SyncTier::default(), SyncTier::Async);
    }

    #[test]
    fn test_logging_section_defaults() {
        let cfg = LoggingSection::default();
        assert_eq!(cfg.level, "info");
    }

    #[test]
    fn test_load_missing_file_returns_defaults() {
        let cfg = ServerConfig::load(Some("/nonexistent/path/config.toml"));
        assert_eq!(cfg.server.port, 6380);
    }

    #[test]
    fn test_load_none_returns_defaults() {
        let cfg = ServerConfig::load(None);
        assert_eq!(cfg.server.port, 6380);
    }

    #[test]
    fn test_minimal_toml_deserialization() {
        let toml_str = r#"
            [server]
            port = 7000
        "#;
        let cfg: ServerConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.server.port, 7000);
        // Defaults should fill in the rest
        assert_eq!(cfg.server.grpc_port, 6381);
        assert_eq!(cfg.engine.shard_count, 64);
    }

    #[test]
    fn test_cluster_mode_deserialization() {
        let toml_str = r#"
            [cluster]
            mode = "swarm"
            default_sync = "strict"
        "#;
        let cfg: ServerConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.cluster.mode, ClusterMode::Swarm);
        assert_eq!(cfg.cluster.default_sync, SyncTier::Strict);
    }
}
