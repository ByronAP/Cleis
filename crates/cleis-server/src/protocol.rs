//! Wire protocol request and response types for the CleisBin protocol.
//!
//! These types are serialized to/from MessagePack and transmitted in [`Frame`]
//! payloads. They are public for use by integration tests and client SDKs.

use serde::{Deserialize, Serialize};

// === Request types ===

/// Request payload for `GET` commands.
#[derive(Serialize, Deserialize)]
pub struct GetRequest {
    pub key: String,
}

/// Request payload for `SET` commands.
#[derive(Serialize, Deserialize)]
pub struct SetRequest {
    pub key: String,
    pub value: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_seconds: Option<u64>,
    #[serde(default)]
    pub if_not_exists: bool,
}

/// Request payload for `DELETE` commands.
#[derive(Serialize, Deserialize)]
pub struct DeleteRequest {
    pub key: String,
}

/// Request payload for `EXISTS` commands.
#[derive(Serialize, Deserialize)]
pub struct ExistsRequest {
    pub key: String,
}

/// Request payload for `MGET` (multi-get) commands.
#[derive(Serialize, Deserialize)]
pub struct MGetRequest {
    pub keys: Vec<String>,
}

/// A single value entry in an `MGET` response.
#[derive(Serialize, Deserialize)]
pub struct MGetValueEntry {
    pub found: bool,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        with = "option_serde_bytes"
    )]
    pub value: Option<Vec<u8>>,
    #[serde(default)]
    pub version_ts: u64,
}

/// Response payload for `MGET` commands.
#[derive(Serialize, Deserialize)]
pub struct MGetResponse {
    pub values: Vec<MGetValueEntry>,
}

/// A single entry in an `MSET` (multi-set) request.
#[derive(Serialize, Deserialize)]
pub struct MSetEntry {
    pub key: String,
    pub value: Vec<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_seconds: Option<u64>,
}

/// Request payload for `MSET` (multi-set) commands.
#[derive(Serialize, Deserialize)]
pub struct MSetRequest {
    pub entries: Vec<MSetEntry>,
}

/// Request payload for `TXN_BEGIN` commands.
#[derive(Serialize, Deserialize, Default)]
pub struct TxnBeginRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

/// Response payload for `TXN_BEGIN` commands.
#[derive(Serialize, Deserialize)]
pub struct TxnBeginResponse {
    pub txn_id: u64,
}

/// Response payload for `TXN_COMMIT` commands.
#[derive(Serialize, Deserialize)]
pub struct TxnCommitResponse {
    pub commit_ts: u64,
}

/// A single operation within a `TXN_EXEC` batch.
#[derive(Serialize, Deserialize)]
pub struct TxnExecOp {
    pub op: String, // "set" | "delete"
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Vec<u8>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl_seconds: Option<u64>,
}

/// Request payload for `TXN_EXEC` commands.
#[derive(Serialize, Deserialize)]
pub struct TxnExecRequest {
    pub ops: Vec<TxnExecOp>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_error: Option<String>, // "rollback" | "continue"
}

/// A per-operation result within a `TXN_EXEC` response.
#[derive(Serialize, Deserialize)]
pub struct TxnExecOpResult {
    pub index: u32,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Response payload for `TXN_EXEC` commands.
#[derive(Serialize, Deserialize)]
pub struct TxnExecResponse {
    pub commit_ts: u64,
    pub ok: bool,
    pub results: Vec<TxnExecOpResult>,
}

/// Response payload for `PING` commands.
#[derive(Serialize, Deserialize)]
pub struct PongResponse {
    pub pong: String,
}

/// Generic success response.
#[derive(Serialize, Deserialize)]
pub struct OkResponse {
    pub ok: bool,
}

/// Response payload for `DELETE` commands.
#[derive(Serialize, Deserialize)]
pub struct DeleteResponse {
    pub deleted: bool,
}

/// Response payload for `EXISTS` commands.
#[derive(Serialize, Deserialize)]
pub struct ExistsResponse {
    pub exists: bool,
}

/// Response payload for `GET` commands.
#[derive(Serialize, Deserialize)]
pub struct GetResponsePayload {
    pub value: Vec<u8>,
    #[serde(default)]
    pub version_ts: u64,
}

/// Generic error response.
#[derive(Serialize, Deserialize)]
pub struct ErrorResponse {
    pub error: String,
}

/// Request payload for `QUERY` (CQL) commands.
#[derive(Serialize, Deserialize)]
pub struct QueryRequest {
    pub cql: String,
}

/// Response payload for `QUERY` (CQL) commands.
#[derive(Serialize, Deserialize)]
pub struct QueryResponse {
    pub collection: String,
    pub rows: Vec<QueryResultRow>,
}

/// A single row in a CQL query result.
#[derive(Serialize, Deserialize)]
pub struct QueryResultRow {
    pub key: String,
    #[serde(with = "serde_bytes")]
    pub value: Vec<u8>,
}

// === INFO / AUTH / CLUSTER_INFO protocol types ===

/// Response payload for `INFO` commands.
#[derive(Serialize, Deserialize)]
pub struct InfoResponse {
    pub version: String,
    pub uptime_seconds: u64,
    pub connected_clients: u64,
    pub used_memory_bytes: u64,
    pub max_memory_bytes: u64,
    /// Headroom reserved for runtime overhead (threads, allocator, etc.)
    #[serde(default)]
    pub headroom_bytes: u64,
    pub total_commands_processed: u64,
    pub shard_count: u64,
    #[serde(default)]
    pub eviction_policy: String,
    #[serde(default)]
    pub worker_threads: u64,
    /// Number of keys stored in cold disk tier (0 if disabled).
    #[serde(default)]
    pub disk_tier_keys: u64,
    /// Approximate disk usage of cold tier in bytes (0 if disabled).
    #[serde(default)]
    pub disk_tier_bytes: u64,
}

/// Request payload for `AUTH` commands.
#[derive(Serialize, Deserialize)]
pub struct AuthRequest {
    pub username: String,
    pub password: String,
}

/// Response payload for `AUTH` commands.
#[derive(Serialize, Deserialize)]
pub struct AuthResponse {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Response payload for `CLUSTER_INFO` commands.
#[derive(Serialize, Deserialize)]
pub struct ClusterInfoResponse {
    pub node_count: u64,
    pub nodes: Vec<ClusterNodeInfoEntry>,
}

/// A single node entry in a `CLUSTER_INFO` response.
#[derive(Serialize, Deserialize)]
pub struct ClusterNodeInfoEntry {
    pub node_id: u64,
    pub address: String,
    pub state: String,
}

// === Subscribe/Unsubscribe protocol types ===

/// Request payload for `SUBSCRIBE` commands.
#[derive(Serialize, Deserialize)]
pub struct SubscribeRequest {
    pub cql: String,
}

/// A single event pushed by the server for subscriptions.
#[derive(Serialize, Deserialize)]
pub struct SubscribeEventPayload {
    pub event_type: String, // "put" | "delete"
    pub key: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<Vec<u8>>,
    pub timestamp: u64,
}

// === DBSIZE / SLOWLOG / CONFIG / FLUSHDB protocol types ===

/// Response payload for `DBSIZE` commands.
#[derive(Serialize, Deserialize)]
pub struct DbSizeResponse {
    pub total_keys: u64,
}

/// A single entry in a `SLOWLOG` response.
#[derive(Serialize, Deserialize)]
pub struct SlowLogEntryDto {
    pub id: u64,
    pub timestamp: u64,
    pub duration_us: u64,
    pub command: String,
}

/// Response payload for `SLOWLOG` commands.
#[derive(Serialize, Deserialize)]
pub struct SlowLogResponseDto {
    pub entries: Vec<SlowLogEntryDto>,
}

/// Request payload for `SLOWLOG` commands.
#[derive(Serialize, Deserialize, Default)]
pub struct SlowLogRequestDto {
    #[serde(default)]
    pub count: u32,
}

/// Response payload for `CONFIG` commands.
#[derive(Serialize, Deserialize)]
pub struct ConfigResponseDto {
    pub config: String, // JSON string
}

/// Response payload for `FLUSHDB` commands.
#[derive(Serialize, Deserialize)]
pub struct FlushDbResponseDto {
    pub ok: bool,
    pub keys_removed: u64,
}

/// Helper module for serializing `Option<Vec<u8>>` as msgpack binary (not array of ints).
mod option_serde_bytes {
    use serde::{self, Deserialize, Deserializer, Serializer};

    pub fn serialize<S>(value: &Option<Vec<u8>>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match value {
            Some(bytes) => serde_bytes::serialize(bytes, serializer),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<Vec<u8>>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let opt: Option<serde_bytes::ByteBuf> = Deserialize::deserialize(deserializer)?;
        Ok(opt.map(|b| b.into_vec()))
    }
}
