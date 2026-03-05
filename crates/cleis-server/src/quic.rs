//! QUIC transport listener for the CleisBin protocol.
//!
//! Provides a QUIC-based alternative to the TCP listener. QUIC offers
//! lower latency (0-RTT resumption) and better performance over lossy
//! network links. Uses the same frame codec and command dispatcher as TCP.

use cleis_codec::FrameCodec;
use cleis_engine::Engine;
use quinn::crypto::rustls::QuicServerConfig;
use std::net::SocketAddr;
use std::sync::Arc;
use tracing::{info, warn};

/// QUIC transport configuration.
///
/// TLS is always enabled — QUIC mandates TLS 1.3. The `tls_config` field
/// allows sharing the same rustls config used by the TCP listener. If not
/// provided (e.g., in tests), a self-signed certificate is generated.
pub struct QuicConfig {
    /// QUIC bind address + port (default: 0.0.0.0:6383).
    pub bind_addr: SocketAddr,
    /// Shared TLS config from the server. If None, generates a self-signed cert.
    pub tls_config: Option<Arc<rustls::ServerConfig>>,
}

impl Default for QuicConfig {
    fn default() -> Self {
        QuicConfig {
            bind_addr: "0.0.0.0:6383".parse().unwrap(),
            tls_config: None,
        }
    }
}

/// Build a quinn ServerConfig with TLS.
///
/// Uses the shared TLS config if provided, otherwise generates self-signed certs.
fn build_server_config(
    quic_config: &QuicConfig,
) -> Result<quinn::ServerConfig, Box<dyn std::error::Error>> {
    let tls_config = if let Some(ref shared) = quic_config.tls_config {
        // Clone and override ALPN for QUIC-specific protocol
        let mut config = rustls::ServerConfig::clone(shared);
        config.alpn_protocols = vec![b"cleisbin/1".to_vec()];
        config
    } else {
        // Standalone: generate self-signed cert (for tests)
        let cert = rcgen::generate_simple_self_signed(vec![
            "localhost".to_string(),
            "127.0.0.1".to_string(),
        ])?;
        let cert_der = rustls::pki_types::CertificateDer::from(cert.cert);
        let key_der = rustls::pki_types::PrivateKeyDer::try_from(cert.key_pair.serialize_der())
            .map_err(|e| format!("key conversion: {}", e))?;

        let mut config = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der], key_der)?;
        config.alpn_protocols = vec![b"cleisbin/1".to_vec()];
        config
    };

    let quic_server_config = QuicServerConfig::try_from(tls_config)?;
    let mut server_config = quinn::ServerConfig::with_crypto(Arc::new(quic_server_config));

    // Tuning: allow concurrent streams per connection
    let transport = Arc::get_mut(&mut server_config.transport).unwrap();
    transport.max_concurrent_bidi_streams(256u32.into());
    transport.max_concurrent_uni_streams(0u32.into());
    // Keep-alive to prevent NAT timeouts
    transport.keep_alive_interval(Some(std::time::Duration::from_secs(15)));

    Ok(server_config)
}

/// Start the QUIC listener. Spawns as a background task.
///
/// Each QUIC connection can open multiple bidirectional streams,
/// each stream handles one request-response pair using the CleisBin
/// frame format (same wire protocol as TCP, but over QUIC streams).
pub async fn start_quic_listener(
    quic_config: QuicConfig,
    engine: Arc<Engine>,
    swarm: Option<Arc<cleis_cluster::SwarmController>>,
    dispatch_ctx: Arc<super::dispatch::DispatchContext>,
) -> Result<(), Box<dyn std::error::Error>> {
    let server_config = build_server_config(&quic_config)?;
    let endpoint = quinn::Endpoint::server(server_config, quic_config.bind_addr)?;
    info!("Cleis QUIC server listening on {}", quic_config.bind_addr);

    while let Some(incoming) = endpoint.accept().await {
        let engine = engine.clone();
        let dctx = dispatch_ctx.clone();
        let swarm = swarm.clone();
        tokio::spawn(async move {
            match incoming.await {
                Ok(connection) => {
                    let remote = connection.remote_address();
                    info!("QUIC connection from {}", remote);
                    handle_quic_connection(connection, engine, swarm, dctx).await;
                }
                Err(e) => {
                    warn!("QUIC incoming connection error: {}", e);
                }
            }
        });
    }

    Ok(())
}

/// Handle a single QUIC connection (multiple concurrent streams).
async fn handle_quic_connection(
    connection: quinn::Connection,
    engine: Arc<Engine>,
    swarm: Option<Arc<cleis_cluster::SwarmController>>,
    dispatch_ctx: Arc<super::dispatch::DispatchContext>,
) {
    let remote = connection.remote_address();

    loop {
        // Accept a new bidirectional stream from the client
        let (send, recv) = match connection.accept_bi().await {
            Ok(s) => s,
            Err(quinn::ConnectionError::ApplicationClosed(_)) => {
                info!("QUIC connection from {} closed by client", remote);
                return;
            }
            Err(e) => {
                warn!("QUIC stream accept error from {}: {}", remote, e);
                return;
            }
        };

        let engine = engine.clone();
        let dctx = dispatch_ctx.clone();
        let swarm = swarm.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_quic_stream(send, recv, engine, swarm, dctx).await {
                warn!("QUIC stream error: {}", e);
            }
        });
    }
}

/// Handle a single QUIC bidirectional stream.
///
/// Protocol: read a CleisBin-framed request, dispatch, write response.
/// Uses raw byte I/O on quinn streams (not AsyncRead/AsyncWrite traits).
async fn handle_quic_stream(
    send: quinn::SendStream,
    recv: quinn::RecvStream,
    engine: Arc<Engine>,
    swarm: Option<Arc<cleis_cluster::SwarmController>>,
    dispatch_ctx: Arc<super::dispatch::DispatchContext>,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    use futures::{SinkExt, StreamExt};
    use tokio_util::codec::{FramedRead, FramedWrite};

    let max_frame = engine.max_value_size as u32 + 1024;
    let mut framed_read = FramedRead::new(recv, FrameCodec::with_max_payload(max_frame));
    let mut framed_write = FramedWrite::new(send, FrameCodec::with_max_payload(max_frame));
    let mut session = super::Session::new();

    while let Some(result) = framed_read.next().await {
        let frame = match result {
            Ok(f) => f,
            Err(e) => {
                warn!("QUIC stream decode error: {}", e);
                break;
            }
        };

        let response =
            super::dispatch::dispatch(&engine, frame, &mut session, swarm.clone(), &dispatch_ctx)
                .await;
        if let Err(e) = framed_write.send(response).await {
            warn!("QUIC stream send error: {}", e);
            break;
        }
    }

    // Unregister any active subscription
    if let Some(sub_id) = session.subscription_id.take() {
        dispatch_ctx.live_query.unregister(sub_id);
    }

    if let Some(txn_id) = session.active_txn.take() {
        warn!(
            "Auto-aborting transaction {:?} on QUIC stream disconnect",
            txn_id
        );
        let _ = engine.txn_mgr.abort(txn_id);
    }

    Ok(())
}
