//! Main Cleis client with full KV, transaction, query, and admin operations.

use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio_util::codec::Framed;
use futures::sink::SinkExt;
use futures::stream::StreamExt;
use tokio_rustls::TlsConnector;
use tokio_rustls::client::TlsStream;

use cleis_codec::{Command, Frame, FrameCodec, FrameFlags, ResponseCode};
use cleis_core::TxnId;

use crate::builder::CleisClientBuilder;
use crate::error::{CleisError, Result};
use crate::transport::Transport;

// ── MaybeTlsStream ──────────────────────────────────────────────────
// Wrapper so Framed can work over either a raw or TLS stream.

enum MaybeTlsStream {
    Plain(TcpStream),
    Tls(TlsStream<TcpStream>),
}

impl AsyncRead for MaybeTlsStream {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            MaybeTlsStream::Plain(s) => Pin::new(s).poll_read(cx, buf),
            MaybeTlsStream::Tls(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for MaybeTlsStream {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<std::io::Result<usize>> {
        match self.get_mut() {
            MaybeTlsStream::Plain(s) => Pin::new(s).poll_write(cx, buf),
            MaybeTlsStream::Tls(s) => Pin::new(s).poll_write(cx, buf),
        }
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            MaybeTlsStream::Plain(s) => Pin::new(s).poll_flush(cx),
            MaybeTlsStream::Tls(s) => Pin::new(s).poll_flush(cx),
        }
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        match self.get_mut() {
            MaybeTlsStream::Plain(s) => Pin::new(s).poll_shutdown(cx),
            MaybeTlsStream::Tls(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

// ── TLS cert verifier that accepts any cert (for self-signed) ────────

#[derive(Debug)]
struct AcceptAnyCert;

impl rustls::client::danger::ServerCertVerifier for AcceptAnyCert {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> std::result::Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> std::result::Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::aws_lc_rs::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}
/// Response from a GET operation.
#[derive(Debug, Clone)]
pub struct GetResponse {
    pub found: bool,
    pub value: Option<Vec<u8>>,
    pub version_ts: u64,
}

/// A row from a CQL query result.
#[derive(Debug, Clone)]
pub struct QueryRow {
    pub key: String,
    pub value: Vec<u8>,
}

/// Response from a CQL QUERY operation.
#[derive(Debug, Clone)]
pub struct QueryResponse {
    pub rows: Vec<QueryRow>,
    pub total_count: u64,
}

/// An operation within a `TXN_EXEC` batch.
#[derive(Debug, Clone, serde::Serialize)]
pub struct TxnExecOp<'a> {
    pub op: &'a str,
    pub key: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub value: Option<&'a [u8]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ttl_seconds: Option<u64>,
}

/// A per-operation result from a `TXN_EXEC` batch.
#[derive(Debug, Clone)]
pub struct TxnExecOpResult {
    pub index: u32,
    pub ok: bool,
    pub error: Option<String>,
}

/// Response from a `TXN_EXEC` batch.
#[derive(Debug, Clone)]
pub struct TxnExecResponse {
    pub commit_ts: u64,
    pub ok: bool,
    pub results: Vec<TxnExecOpResult>,
}

/// An active MVCC transaction.
pub struct Transaction {
    txn_id: u64,
    conn: Arc<CleisBinConn>,
    completed: bool,
}

impl Transaction {
    /// Read a key within the transaction's snapshot.
    pub async fn get(&self, key: &str) -> Result<GetResponse> {
        let payload = rmp_serde::to_vec_named(&KeyPayload { key })
            .map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;
        let resp = self.conn.request(Command::TxnGet, &payload, Some(self.txn_id)).await;
        match resp {
            Ok(frame) => parse_get_response(frame),
            Err(CleisError::NotFound) => Ok(GetResponse { found: false, value: None, version_ts: 0 }),
            Err(e) => Err(e),
        }
    }

    /// Write a key within the transaction (buffered until commit).
    pub async fn set(&mut self, key: &str, value: &[u8]) -> Result<bool> {
        let payload = rmp_serde::to_vec_named(&SetPayload { key, value, ttl_seconds: 0 })
            .map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;
        let resp = self.conn.request(Command::TxnSet, &payload, Some(self.txn_id)).await?;
        parse_ok_response(resp)
    }

    /// Mark a key for deletion within the transaction.
    pub async fn delete(&mut self, key: &str) -> Result<bool> {
        let payload = rmp_serde::to_vec_named(&KeyPayload { key })
            .map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;
        let resp = self.conn.request(Command::TxnDelete, &payload, Some(self.txn_id)).await?;
        parse_deleted_response(resp)
    }

    /// Commit the transaction.
    pub async fn commit(&mut self) -> Result<u64> {
        let payload = rmp_serde::to_vec_named(&EmptyPayload {})
            .map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;
        let resp = self.conn.request(Command::TxnCommit, &payload, Some(self.txn_id)).await?;
        self.completed = true;
        let result: CommitResponseRaw = rmp_serde::from_slice(&resp.payload)
            .map_err(|e| CleisError::MsgpackDecode(e.to_string()))?;
        Ok(result.commit_ts)
    }

    /// Abort the transaction, discarding all buffered writes.
    pub async fn abort(&mut self) -> Result<()> {
        let payload = rmp_serde::to_vec_named(&EmptyPayload {})
            .map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;
        let _resp = self.conn.request(Command::TxnAbort, &payload, Some(self.txn_id)).await?;
        self.completed = true;
        Ok(())
    }
}

impl Drop for Transaction {
    fn drop(&mut self) {
        if !self.completed {
            tracing::warn!(txn_id = self.txn_id, "transaction dropped without commit/abort");
        }
    }
}

// ── Internal CleisBin connection ─────────────────────────────────────

struct CleisBinConn {
    framed: Mutex<Framed<MaybeTlsStream, FrameCodec>>,
    next_id: AtomicU64,
}

impl CleisBinConn {
    async fn connect(addr: &str, tls: bool) -> Result<Self> {
        let stream = TcpStream::connect(addr).await
            .map_err(|e| CleisError::Connection(e.to_string()))?;
        stream.set_nodelay(true).ok();

        let wrapped: MaybeTlsStream = if tls {
            // Accept any server certificate (needed for self-signed certs)
            let crypto = rustls::ClientConfig::builder()
                .dangerous()
                .with_custom_certificate_verifier(Arc::new(AcceptAnyCert))
                .with_no_client_auth();
            let connector = TlsConnector::from(Arc::new(crypto));
            let dns = rustls::pki_types::ServerName::try_from("localhost")
                .map_err(|e| CleisError::Connection(format!("invalid server name: {e}")))?;
            let tls_stream = connector.connect(dns, stream).await
                .map_err(|e| CleisError::Connection(format!("TLS handshake failed: {e}")))?;
            MaybeTlsStream::Tls(tls_stream)
        } else {
            MaybeTlsStream::Plain(stream)
        };

        let framed = Framed::new(wrapped, FrameCodec::new());
        Ok(Self {
            framed: Mutex::new(framed),
            next_id: AtomicU64::new(1),
        })
    }

    async fn request(&self, cmd: Command, payload: &[u8], txn_id: Option<u64>) -> Result<Frame> {
        self.request_with_flags(cmd, payload, txn_id, FrameFlags::empty()).await
    }

    async fn request_with_flags(&self, cmd: Command, payload: &[u8], txn_id: Option<u64>, extra_flags: FrameFlags) -> Result<Frame> {
        let corr_id = self.next_id.fetch_add(1, Ordering::Relaxed);
        let mut flags = extra_flags;
        if txn_id.is_some() {
            flags |= FrameFlags::TXN;
        }

        let frame = Frame {
            correlation_id: corr_id,
            flags,
            code: cmd.code(),
            txn_id: txn_id.map(TxnId::new),
            payload: Bytes::copy_from_slice(payload),
        };

        let mut framed = self.framed.lock().await;
        framed.send(frame).await
            .map_err(|e| CleisError::Io(std::io::Error::new(std::io::ErrorKind::Other, e.to_string())))?;

        let resp: Frame = framed.next().await
            .ok_or_else(|| CleisError::Connection("connection closed".into()))?
            .map_err(|e| CleisError::Io(std::io::Error::new(std::io::ErrorKind::Other, e.to_string())))?;

        // Check for error response codes
        if let Ok(code) = ResponseCode::from_code(resp.code) {
            if code != ResponseCode::Ok {
                return Err(CleisError::from_response_code(code, None));
            }
        }

        Ok(resp)
    }
}

// ── CleisClient ──────────────────────────────────────────────────────

/// The main Cleis client supporting all operations.
pub struct CleisClient {
    conn: Arc<CleisBinConn>,
    _transport: Transport,
}

impl CleisClient {
    /// Create a new builder.
    pub fn builder() -> CleisClientBuilder {
        CleisClientBuilder::new()
    }

    /// Internal: connect to the server.
    pub(crate) async fn connect(
        endpoint: String,
        transport: Transport,
        tls: bool,
        _timeout: Duration,
    ) -> Result<Self> {
        match transport {
            Transport::CleisBin => {
                let conn = CleisBinConn::connect(&endpoint, tls).await?;
                Ok(Self {
                    conn: Arc::new(conn),
                    _transport: transport,
                })
            }
            Transport::Grpc | Transport::Quic => {
                // TODO: Implement gRPC transport using cleis-proto stubs
                Err(CleisError::Connection(
                    "gRPC transport not yet implemented in Rust client — use CleisBin".into(),
                ))
            }
        }
    }

    // ── KV Operations ────────────────────────────────────────────────

    /// Get the value of a key.
    pub async fn get(&self, key: &str) -> Result<GetResponse> {
        let payload = rmp_serde::to_vec_named(&KeyPayload { key })
            .map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;
        let resp = self.conn.request(Command::Get, &payload, None).await;
        match resp {
            Ok(frame) => parse_get_response(frame),
            Err(CleisError::NotFound) => Ok(GetResponse { found: false, value: None, version_ts: 0 }),
            Err(e) => Err(e),
        }
    }

    /// Set a key-value pair.
    pub async fn set(&self, key: &str, value: &[u8]) -> Result<bool> {
        self.set_with_options(key, value, 0, false, false).await
    }

    /// Delete a key.
    pub async fn delete(&self, key: &str) -> Result<bool> {
        let payload = rmp_serde::to_vec_named(&KeyPayload { key })
            .map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;
        let resp = self.conn.request(Command::Delete, &payload, None).await?;
        parse_deleted_response(resp)
    }

    /// Check if a key exists.
    pub async fn exists(&self, key: &str) -> Result<bool> {
        let payload = rmp_serde::to_vec_named(&KeyPayload { key })
            .map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;
        let resp = self.conn.request(Command::Exists, &payload, None).await?;
        let result: ExistsResponseRaw = rmp_serde::from_slice(&resp.payload)
            .map_err(|e| CleisError::MsgpackDecode(e.to_string()))?;
        Ok(result.exists)
    }

    /// Get multiple keys at once.
    pub async fn mget(&self, keys: &[&str]) -> Result<Vec<GetResponse>> {
        let payload = rmp_serde::to_vec_named(&MGetPayload { keys })
            .map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;
        let resp = self.conn.request(Command::MGet, &payload, None).await?;
        let result: MGetResponseRaw = rmp_serde::from_slice(&resp.payload)
            .map_err(|e| CleisError::MsgpackDecode(e.to_string()))?;
        Ok(result.values.into_iter().map(|v| {
            if v.found {
                GetResponse { found: true, value: v.value, version_ts: v.version_ts }
            } else {
                GetResponse { found: false, value: None, version_ts: 0 }
            }
        }).collect())
    }

    /// Set multiple key-value pairs atomically.
    pub async fn mset(&self, entries: &[(&str, &[u8])]) -> Result<bool> {
        let entries_vec: Vec<SetPayload<'_>> = entries.iter()
            .map(|(k, v)| SetPayload { key: k, value: v, ttl_seconds: 0 })
            .collect();
        let payload = rmp_serde::to_vec_named(&MSetPayload { entries: &entries_vec })
            .map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;
        let resp = self.conn.request(Command::MSet, &payload, None).await?;
        parse_ok_response(resp)
    }

    // ── Query Operations ─────────────────────────────────────────────

    /// Execute a CQL query.
    pub async fn query(&self, cql: &str) -> Result<QueryResponse> {
        let payload = rmp_serde::to_vec_named(&CqlPayload { cql })
            .map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;
        let resp = self.conn.request(Command::Query, &payload, None).await?;
        let result: QueryResponseRaw = rmp_serde::from_slice(&resp.payload)
            .map_err(|e| CleisError::MsgpackDecode(e.to_string()))?;
        Ok(QueryResponse {
            rows: result.rows.into_iter().map(|r| QueryRow { key: r.key, value: r.value }).collect(),
            total_count: result.total_count,
        })
    }

    // ── Transaction Operations ───────────────────────────────────────

    /// Begin a new MVCC transaction.
    pub async fn begin(&self) -> Result<Transaction> {
        self.begin_with_timeout(Duration::from_secs(30)).await
    }

    /// Begin a transaction with a custom timeout.
    pub async fn begin_with_timeout(&self, timeout: Duration) -> Result<Transaction> {
        let payload = rmp_serde::to_vec_named(&TxnBeginPayload {
            timeout_ms: timeout.as_millis() as u64,
        }).map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;

        let resp = self.conn.request(Command::TxnBegin, &payload, None).await?;
        let result: TxnBeginResponseRaw = rmp_serde::from_slice(&resp.payload)
            .map_err(|e| CleisError::MsgpackDecode(e.to_string()))?;

        Ok(Transaction {
            txn_id: result.txn_id,
            conn: Arc::clone(&self.conn),
            completed: false,
        })
    }

    /// Execute multiple operations as a single transaction in one round-trip.
    pub async fn exec(&self, ops: &[TxnExecOp<'_>], on_error: Option<&str>) -> Result<TxnExecResponse> {
        let payload = rmp_serde::to_vec_named(&TxnExecPayload { ops, on_error })
            .map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;
        let resp = self.conn.request(Command::TxnExec, &payload, None).await?;
        let raw: TxnExecResponseRaw = rmp_serde::from_slice(&resp.payload)
            .map_err(|e| CleisError::MsgpackDecode(e.to_string()))?;
        Ok(TxnExecResponse {
            commit_ts: raw.commit_ts,
            ok: raw.ok,
            results: raw.results.into_iter().map(|r| TxnExecOpResult {
                index: r.index,
                ok: r.ok,
                error: r.error,
            }).collect(),
        })
    }

    // ── Admin Operations ─────────────────────────────────────────────

    /// Ping the server.
    pub async fn ping(&self) -> Result<String> {
        let payload = rmp_serde::to_vec_named(&EmptyPayload {})
            .map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;
        let resp = self.conn.request(Command::Ping, &payload, None).await?;
        let result: PingResponseRaw = rmp_serde::from_slice(&resp.payload)
            .map_err(|e| CleisError::MsgpackDecode(e.to_string()))?;
        Ok(result.pong)
    }

    /// Set a key-value pair with full options including sync_ack.
    pub async fn set_with_options(&self, key: &str, value: &[u8], ttl_seconds: u64, if_not_exists: bool, sync_ack: bool) -> Result<bool> {
        let payload = rmp_serde::to_vec_named(&SetFullPayload {
            key, value, ttl_seconds, if_not_exists,
        }).map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;
        let flags = if sync_ack { FrameFlags::SYNC_ACK } else { FrameFlags::empty() };
        let resp = self.conn.request_with_flags(Command::Set, &payload, None, flags).await?;
        parse_ok_response(resp)
    }

    /// Return server information.
    pub async fn info(&self) -> Result<InfoResponse> {
        let payload = rmp_serde::to_vec_named(&EmptyPayload {})
            .map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;
        let resp = self.conn.request(Command::Info, &payload, None).await?;
        let raw: InfoResponseRaw = rmp_serde::from_slice(&resp.payload)
            .map_err(|e| CleisError::MsgpackDecode(e.to_string()))?;
        Ok(InfoResponse {
            version: raw.version,
            uptime_seconds: raw.uptime_seconds,
            connected_clients: raw.connected_clients,
            used_memory_bytes: raw.used_memory_bytes,
            max_memory_bytes: raw.max_memory_bytes,
            total_commands_processed: raw.total_commands_processed,
            shard_count: raw.shard_count,
        })
    }

    /// Authenticate this connection.
    pub async fn auth(&self, username: &str, password: &str) -> Result<bool> {
        let payload = rmp_serde::to_vec_named(&AuthPayload { username, password })
            .map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;
        let resp = self.conn.request(Command::Auth, &payload, None).await?;
        if resp.code == ResponseCode::AuthFailed.code() {
            return Ok(false);
        }
        let raw: OkResponseRaw = rmp_serde::from_slice(&resp.payload)
            .map_err(|e| CleisError::MsgpackDecode(e.to_string()))?;
        Ok(raw.ok)
    }

    /// Return cluster topology information.
    pub async fn cluster_info(&self) -> Result<ClusterInfoResponse> {
        let payload = rmp_serde::to_vec_named(&EmptyPayload {})
            .map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;
        let resp = self.conn.request(Command::ClusterInfo, &payload, None).await?;
        let raw: ClusterInfoResponseRaw = rmp_serde::from_slice(&resp.payload)
            .map_err(|e| CleisError::MsgpackDecode(e.to_string()))?;
        Ok(ClusterInfoResponse {
            node_count: raw.node_count,
            nodes: raw.nodes.into_iter().map(|n| ClusterNodeInfo {
                node_id: n.node_id,
                address: n.address,
                state: n.state,
            }).collect(),
        })
    }

    /// Subscribe to a CQL query. Returns the initial result snapshot.
    pub async fn subscribe(&self, cql: &str) -> Result<QueryResponse> {
        let payload = rmp_serde::to_vec_named(&CqlPayload { cql })
            .map_err(|e| CleisError::MsgpackEncode(e.to_string()))?;
        let resp = self.conn.request(Command::Subscribe, &payload, None).await?;
        let result: QueryResponseRaw = rmp_serde::from_slice(&resp.payload)
            .map_err(|e| CleisError::MsgpackDecode(e.to_string()))?;
        Ok(QueryResponse {
            rows: result.rows.into_iter().map(|r| QueryRow { key: r.key, value: r.value }).collect(),
            total_count: result.total_count,
        })
    }
}

// ── Serde DTOs (request) ─────────────────────────────────────────────

#[derive(serde::Serialize)]
struct KeyPayload<'a> {
    key: &'a str,
}

#[derive(serde::Serialize)]
struct SetPayload<'a> {
    key: &'a str,
    value: &'a [u8],
    ttl_seconds: u64,
}

#[derive(serde::Serialize)]
struct SetFullPayload<'a> {
    key: &'a str,
    value: &'a [u8],
    ttl_seconds: u64,
    if_not_exists: bool,
}

#[derive(serde::Serialize)]
struct MGetPayload<'a> {
    keys: &'a [&'a str],
}

#[derive(serde::Serialize)]
struct MSetPayload<'a> {
    entries: &'a [SetPayload<'a>],
}

#[derive(serde::Serialize)]
struct CqlPayload<'a> {
    cql: &'a str,
}

#[derive(serde::Serialize)]
struct TxnBeginPayload {
    timeout_ms: u64,
}

#[derive(serde::Serialize)]
struct EmptyPayload {}

#[derive(serde::Serialize)]
struct TxnExecPayload<'a> {
    ops: &'a [TxnExecOp<'a>],
    #[serde(skip_serializing_if = "Option::is_none")]
    on_error: Option<&'a str>,
}

// ── Serde DTOs (response) ────────────────────────────────────────────

#[derive(serde::Deserialize)]
struct OkResponseRaw {
    ok: bool,
}

#[derive(serde::Deserialize)]
struct DeletedResponseRaw {
    deleted: bool,
}

#[derive(serde::Deserialize)]
struct ExistsResponseRaw {
    exists: bool,
}

#[derive(serde::Deserialize)]
struct GetResponseRaw {
    value: Option<Vec<u8>>,
    #[serde(default)]
    version_ts: u64,
}

#[derive(serde::Deserialize)]
struct MGetItemRaw {
    #[serde(default)]
    found: bool,
    #[serde(default)]
    value: Option<Vec<u8>>,
    #[serde(default)]
    version_ts: u64,
}

#[derive(serde::Deserialize)]
struct MGetResponseRaw {
    values: Vec<MGetItemRaw>,
}

#[derive(serde::Deserialize)]
struct QueryRowRaw {
    key: String,
    value: Vec<u8>,
}

#[derive(serde::Deserialize)]
struct QueryResponseRaw {
    #[serde(default)]
    rows: Vec<QueryRowRaw>,
    #[serde(default)]
    total_count: u64,
}

#[derive(serde::Deserialize)]
struct TxnBeginResponseRaw {
    txn_id: u64,
}

#[derive(serde::Deserialize)]
struct CommitResponseRaw {
    commit_ts: u64,
}

#[derive(serde::Deserialize)]
struct TxnExecOpResultRaw {
    index: u32,
    ok: bool,
    #[serde(default)]
    error: Option<String>,
}

#[derive(serde::Deserialize)]
struct TxnExecResponseRaw {
    #[serde(default)]
    commit_ts: u64,
    #[serde(default)]
    ok: bool,
    #[serde(default)]
    results: Vec<TxnExecOpResultRaw>,
}

#[derive(serde::Deserialize)]
struct PingResponseRaw {
    pong: String,
}

#[derive(serde::Serialize)]
struct AuthPayload<'a> {
    username: &'a str,
    password: &'a str,
}

#[derive(serde::Deserialize)]
struct InfoResponseRaw {
    #[serde(default)] version: String,
    #[serde(default)] uptime_seconds: u64,
    #[serde(default)] connected_clients: u64,
    #[serde(default)] used_memory_bytes: u64,
    #[serde(default)] max_memory_bytes: u64,
    #[serde(default)] total_commands_processed: u64,
    #[serde(default)] shard_count: u64,
}

/// Server information response.
pub struct InfoResponse {
    pub version: String,
    pub uptime_seconds: u64,
    pub connected_clients: u64,
    pub used_memory_bytes: u64,
    pub max_memory_bytes: u64,
    pub total_commands_processed: u64,
    pub shard_count: u64,
}

#[derive(serde::Deserialize)]
struct ClusterNodeRaw {
    #[serde(default)] node_id: u64,
    #[serde(default)] address: String,
    #[serde(default)] state: String,
}

#[derive(serde::Deserialize)]
struct ClusterInfoResponseRaw {
    #[serde(default)] node_count: u64,
    #[serde(default)] nodes: Vec<ClusterNodeRaw>,
}

/// Cluster node information.
pub struct ClusterNodeInfo {
    pub node_id: u64,
    pub address: String,
    pub state: String,
}

/// Cluster information response.
pub struct ClusterInfoResponse {
    pub node_count: u64,
    pub nodes: Vec<ClusterNodeInfo>,
}

// ── Response parsing helpers ─────────────────────────────────────────

fn parse_get_response(frame: Frame) -> Result<GetResponse> {
    // Server sends raw value bytes directly as payload
    Ok(GetResponse {
        found: true,
        value: Some(frame.payload.to_vec()),
        version_ts: 0,
    })
}

fn parse_ok_response(frame: Frame) -> Result<bool> {
    let raw: OkResponseRaw = rmp_serde::from_slice(&frame.payload)
        .map_err(|e| CleisError::MsgpackDecode(e.to_string()))?;
    Ok(raw.ok)
}

fn parse_deleted_response(frame: Frame) -> Result<bool> {
    let raw: DeletedResponseRaw = rmp_serde::from_slice(&frame.payload)
        .map_err(|e| CleisError::MsgpackDecode(e.to_string()))?;
    Ok(raw.deleted)
}

