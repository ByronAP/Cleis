//! TCP sync transport for peer-to-peer sync message delivery.
//!
//! Provides a connection pool per peer with length-prefixed framing.
//! Each sync message is serialized as: `[4-byte LE length][msgpack payload]`.
//! Multiple connections per peer prevent head-of-line blocking under load.

use crate::sync_proto::{SyncMessage, decode_sync, encode_sync};
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tracing::{debug, warn};

/// Default number of TCP connections per peer.
const DEFAULT_POOL_SIZE: usize = 4;

/// A pool of TCP connections to a single peer.
pub struct PeerPool {
    addr: SocketAddr,
    pool: Mutex<VecDeque<TcpStream>>,
    pool_size: usize,
    /// Swarm name for peer authentication (empty = auth disabled).
    swarm_name: String,
    /// Swarm password for peer authentication.
    swarm_password: String,
}

impl PeerPool {
    /// Create a new connection pool for a peer.
    pub fn new(addr: SocketAddr, pool_size: usize) -> Self {
        PeerPool {
            addr,
            pool: Mutex::new(VecDeque::with_capacity(pool_size)),
            pool_size,
            swarm_name: String::new(),
            swarm_password: String::new(),
        }
    }

    /// Create a new connection pool with swarm authentication credentials.
    pub fn new_with_auth(
        addr: SocketAddr,
        pool_size: usize,
        swarm_name: String,
        swarm_password: String,
    ) -> Self {
        PeerPool {
            addr,
            pool: Mutex::new(VecDeque::with_capacity(pool_size)),
            pool_size,
            swarm_name,
            swarm_password,
        }
    }

    /// Get a connection from the pool, or create a new one.
    async fn acquire(&self) -> Option<TcpStream> {
        // Try to grab an existing connection
        {
            let mut pool = self.pool.lock().await;
            if let Some(stream) = pool.pop_front() {
                return Some(stream);
            }
        }
        // Create a new connection with 2s timeout
        match tokio::time::timeout(
            std::time::Duration::from_secs(2),
            TcpStream::connect(self.addr),
        )
        .await
        {
            Ok(Ok(stream)) => {
                let _ = stream.set_nodelay(true);
                debug!("Connected to peer at {}", self.addr);
                // Perform swarm authentication if credentials are configured
                if !self.swarm_password.is_empty() {
                    match self.authenticate(stream).await {
                        Ok(authed_stream) => Some(authed_stream),
                        Err(e) => {
                            warn!("Swarm auth to peer {} failed: {}", self.addr, e);
                            None
                        }
                    }
                } else {
                    Some(stream)
                }
            }
            Ok(Err(e)) => {
                warn!("Failed to connect to peer {}: {}", self.addr, e);
                None
            }
            Err(_) => {
                warn!("Connection to peer {} timed out", self.addr);
                None
            }
        }
    }

    /// Perform the authentication handshake on a newly opened connection.
    async fn authenticate(&self, mut stream: TcpStream) -> Result<TcpStream, String> {
        let auth_msg = SyncMessage::Authenticate {
            swarm_name: self.swarm_name.clone(),
            password: self.swarm_password.clone(),
        };
        send_frame(&mut stream, &auth_msg).await?;
        let resp = read_frame(&mut stream).await?;
        match resp {
            SyncMessage::AuthResponse { success: true, .. } => Ok(stream),
            SyncMessage::AuthResponse { message, .. } => {
                Err(format!("peer rejected auth: {}", message))
            }
            other => Err(format!("unexpected auth response: {:?}", other)),
        }
    }

    /// Return a connection to the pool (if pool isn't full) or drop it.
    async fn release(&self, stream: TcpStream) {
        let mut pool = self.pool.lock().await;
        if pool.len() < self.pool_size {
            pool.push_back(stream);
        }
        // else: drop the excess connection
    }

    /// Send a sync message and wait for a response (request-response).
    ///
    /// Returns `None` if the peer is unreachable or the response can't be read.
    pub async fn send_recv(&self, msg: &SyncMessage) -> Option<SyncMessage> {
        let mut stream = self.acquire().await?;

        match send_and_receive(&mut stream, msg).await {
            Ok(resp) => {
                self.release(stream).await;
                Some(resp)
            }
            Err(e) => {
                warn!("Sync exchange with {} failed: {}", self.addr, e);
                // Don't return broken connection to pool
                None
            }
        }
    }

    /// Send a sync message without waiting for a response (fire-and-forget).
    pub async fn send_only(&self, msg: &SyncMessage) {
        if let Some(mut stream) = self.acquire().await {
            match send_frame(&mut stream, msg).await {
                Ok(()) => {
                    self.release(stream).await;
                }
                Err(e) => {
                    warn!("Sync send to {} failed: {}", self.addr, e);
                }
            }
        }
    }

    /// Get the peer address.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }
}

/// Default pool size for new peer pools.
pub fn default_pool_size() -> usize {
    DEFAULT_POOL_SIZE
}

// ── Wire protocol helpers ───────────────────────────────────────────

/// Send a length-prefixed msgpack frame.
async fn send_frame(stream: &mut TcpStream, msg: &SyncMessage) -> Result<(), String> {
    let data = encode_sync(msg)?;
    let len = (data.len() as u32).to_le_bytes();
    stream
        .write_all(&len)
        .await
        .map_err(|e| format!("write len: {}", e))?;
    stream
        .write_all(&data)
        .await
        .map_err(|e| format!("write data: {}", e))?;
    stream.flush().await.map_err(|e| format!("flush: {}", e))?;
    Ok(())
}

/// Read a length-prefixed msgpack frame.
pub async fn read_frame(stream: &mut TcpStream) -> Result<SyncMessage, String> {
    let mut len_buf = [0u8; 4];
    stream
        .read_exact(&mut len_buf)
        .await
        .map_err(|e| format!("read len: {}", e))?;
    let len = u32::from_le_bytes(len_buf) as usize;

    if len > 64 * 1024 * 1024 {
        return Err(format!("sync frame too large: {} bytes", len));
    }

    let mut data = vec![0u8; len];
    stream
        .read_exact(&mut data)
        .await
        .map_err(|e| format!("read data: {}", e))?;
    decode_sync(&data)
}

/// Send a message and read the response on the same connection.
async fn send_and_receive(
    stream: &mut TcpStream,
    msg: &SyncMessage,
) -> Result<SyncMessage, String> {
    send_frame(stream, msg).await?;
    read_frame(stream).await
}

/// Send a response frame (used by the sync listener).
pub async fn send_response(stream: &mut TcpStream, msg: &SyncMessage) -> Result<(), String> {
    send_frame(stream, msg).await
}

/// Create a new peer pool with default settings.
pub fn new_peer_pool(addr: SocketAddr) -> Arc<PeerPool> {
    Arc::new(PeerPool::new(addr, DEFAULT_POOL_SIZE))
}

/// Create a new peer pool with swarm authentication credentials.
pub fn new_peer_pool_with_auth(
    addr: SocketAddr,
    swarm_name: String,
    swarm_password: String,
) -> Arc<PeerPool> {
    Arc::new(PeerPool::new_with_auth(
        addr,
        DEFAULT_POOL_SIZE,
        swarm_name,
        swarm_password,
    ))
}
