//! Point-to-point peer mesh for swarm sync communication.
//!
//! The [`PeerMesh`] maintains connections to all known cluster peers and
//! provides unicast, multicast, and broadcast message delivery for the
//! swarm sync protocol. Each peer has a connection pool for parallel I/O.

use crate::sync_proto::SyncMessage;
use crate::sync_transport::PeerPool;
use crate::transport_probe::ResolvedTransport;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::{Mutex, Semaphore};
use tracing::{debug, info, warn};

/// Represents a connection to a single peer node.
pub struct PeerConnection {
    pub node_id: u64,
    pub addr: SocketAddr,
    pub connected: bool,
    /// Resolved transport protocol for this peer.
    pub transport: ResolvedTransport,
    /// Connection pool for sync messages.
    pub pool: Arc<PeerPool>,
}

/// Manages persistent connections to all peer nodes.
///
/// Every sync message goes direct point-to-point — no forwarding, no gossip.
/// Each peer has a connection pool to avoid head-of-line blocking.
pub struct PeerMesh {
    /// This node's ID.
    local_node_id: u64,
    /// Connected peers.
    peers: Arc<Mutex<HashMap<u64, PeerConnection>>>,
    /// Semaphore limiting concurrent outbound sync operations.
    outbound_semaphore: Arc<Semaphore>,
    /// Semaphore limiting concurrent inbound sync operations.
    inbound_semaphore: Arc<Semaphore>,
    /// Swarm name for peer authentication (empty password = auth disabled).
    swarm_name: String,
    /// Swarm password for peer authentication.
    swarm_password: String,
}

/// Result of broadcasting a message and collecting responses.
#[derive(Debug)]
pub struct BroadcastResult {
    /// Responses received from peers.
    pub responses: Vec<(u64, SyncMessage)>,
    /// Peers that didn't respond (unreachable).
    pub unreachable: Vec<u64>,
}

impl BroadcastResult {
    /// Check if quorum is met.
    pub fn quorum_met(&self, quorum_size: usize) -> bool {
        if quorum_size == 0 {
            self.unreachable.is_empty()
        } else {
            self.responses.len() >= quorum_size
        }
    }
}

impl PeerMesh {
    /// Create a new peer mesh.
    ///
    /// `max_outbound` and `max_inbound` control concurrent sync operations via semaphores.
    pub fn new(local_node_id: u64, max_outbound: usize, max_inbound: usize) -> Self {
        PeerMesh {
            local_node_id,
            peers: Arc::new(Mutex::new(HashMap::new())),
            outbound_semaphore: Arc::new(Semaphore::new(max_outbound)),
            inbound_semaphore: Arc::new(Semaphore::new(max_inbound)),
            swarm_name: String::new(),
            swarm_password: String::new(),
        }
    }

    /// Create a new peer mesh with swarm authentication credentials.
    pub fn new_with_auth(
        local_node_id: u64,
        max_outbound: usize,
        max_inbound: usize,
        swarm_name: String,
        swarm_password: String,
    ) -> Self {
        PeerMesh {
            local_node_id,
            peers: Arc::new(Mutex::new(HashMap::new())),
            outbound_semaphore: Arc::new(Semaphore::new(max_outbound)),
            inbound_semaphore: Arc::new(Semaphore::new(max_inbound)),
            swarm_name,
            swarm_password,
        }
    }

    /// Add a peer to the mesh.
    pub async fn add_peer(&self, node_id: u64, addr: SocketAddr, transport: ResolvedTransport) {
        let pool = if self.swarm_password.is_empty() {
            Arc::new(PeerPool::new(addr, 4))
        } else {
            Arc::new(PeerPool::new_with_auth(
                addr,
                4,
                self.swarm_name.clone(),
                self.swarm_password.clone(),
            ))
        };
        let mut peers = self.peers.lock().await;
        peers.insert(
            node_id,
            PeerConnection {
                node_id,
                addr,
                connected: false,
                transport,
                pool,
            },
        );
        info!(
            "Added peer node {} at {} (transport: {})",
            node_id, addr, transport
        );
    }

    /// Remove a peer from the mesh.
    pub async fn remove_peer(&self, node_id: u64) {
        let mut peers = self.peers.lock().await;
        peers.remove(&node_id);
        info!("Removed peer node {}", node_id);
    }

    /// Get the list of connected peer IDs.
    pub async fn connected_peers(&self) -> Vec<u64> {
        let peers = self.peers.lock().await;
        peers
            .values()
            .filter(|p| p.connected)
            .map(|p| p.node_id)
            .collect()
    }

    /// Get total peer count (connected + disconnected).
    pub async fn peer_count(&self) -> usize {
        self.peers.lock().await.len()
    }

    /// Broadcast a message to all peers (fire-and-forget).
    ///
    /// Sends to each peer in parallel via their connection pools.
    /// Messages are dropped silently for unreachable peers.
    pub async fn broadcast(&self, msg: SyncMessage) {
        let pools: Vec<(u64, Arc<PeerPool>)> = {
            let peers = self.peers.lock().await;
            peers
                .iter()
                .map(|(id, p)| (*id, Arc::clone(&p.pool)))
                .collect()
        };

        for (node_id, pool) in pools {
            let msg = msg.clone();
            let sem = self.outbound_semaphore.clone();
            tokio::spawn(async move {
                let _permit = match sem.try_acquire() {
                    Ok(p) => p,
                    Err(_) => {
                        warn!("Outbound semaphore full, dropping sync to node {}", node_id);
                        return;
                    }
                };
                pool.send_only(&msg).await;
            });
        }
    }

    /// Send a message to a specific peer and wait for response.
    pub async fn send_to(&self, node_id: u64, msg: SyncMessage) -> bool {
        let pool = {
            let peers = self.peers.lock().await;
            peers.get(&node_id).map(|p| Arc::clone(&p.pool))
        };
        match pool {
            Some(pool) => pool.send_recv(&msg).await.is_some(),
            None => false,
        }
    }

    /// Broadcast a message and collect responses until quorum is met or timeout.
    ///
    /// Sends to each peer in parallel and collects responses.
    /// In strict/ACID mode, this is used for lock requests and 2PC prepare.
    pub async fn broadcast_and_collect(
        &self,
        msg: SyncMessage,
        _expected_responses: usize,
        timeout: std::time::Duration,
    ) -> BroadcastResult {
        let pools: Vec<(u64, Arc<PeerPool>)> = {
            let peers = self.peers.lock().await;
            peers
                .iter()
                .map(|(id, p)| (*id, Arc::clone(&p.pool)))
                .collect()
        };

        let peer_ids: Vec<u64> = pools.iter().map(|(id, _)| *id).collect();

        // Spawn parallel send_recv tasks, one per peer
        let mut handles = Vec::with_capacity(pools.len());
        for (node_id, pool) in pools {
            let msg = msg.clone();
            let sem = self.outbound_semaphore.clone();
            handles.push(tokio::spawn(async move {
                let _permit = match sem.acquire().await {
                    Ok(p) => p,
                    Err(_) => return (node_id, None),
                };
                let result = tokio::time::timeout(timeout, pool.send_recv(&msg)).await;
                match result {
                    Ok(resp) => (node_id, resp),
                    Err(_) => {
                        warn!("Sync to peer {} timed out", node_id);
                        (node_id, None)
                    }
                }
            }));
        }

        // Collect all results (with global timeout)
        let mut responses = Vec::new();
        let mut unreachable = Vec::new();

        let deadline = tokio::time::Instant::now() + timeout;
        for handle in handles {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            match tokio::time::timeout(remaining, handle).await {
                Ok(Ok((node_id, Some(resp)))) => {
                    debug!("Got sync response from peer {}", node_id);
                    responses.push((node_id, resp));
                }
                Ok(Ok((node_id, None))) => {
                    unreachable.push(node_id);
                }
                Ok(Err(e)) => {
                    warn!("Sync task join error: {}", e);
                }
                Err(_) => {
                    // Remaining peers timed out — add all unprocessed as unreachable
                    for id in &peer_ids {
                        if !responses.iter().any(|(rid, _)| rid == id) && !unreachable.contains(id)
                        {
                            unreachable.push(*id);
                        }
                    }
                    break;
                }
            }
        }

        BroadcastResult {
            responses,
            unreachable,
        }
    }

    /// Mark a peer as connected.
    pub async fn set_connected(&self, node_id: u64, connected: bool) {
        let mut peers = self.peers.lock().await;
        if let Some(peer) = peers.get_mut(&node_id) {
            peer.connected = connected;
        }
    }

    /// Acquire an outbound semaphore permit.
    pub async fn acquire_outbound(&self) -> Result<tokio::sync::SemaphorePermit<'_>, ()> {
        self.outbound_semaphore.acquire().await.map_err(|_| ())
    }

    /// Acquire an inbound semaphore permit.
    pub async fn acquire_inbound(&self) -> Result<tokio::sync::SemaphorePermit<'_>, ()> {
        self.inbound_semaphore.acquire().await.map_err(|_| ())
    }

    /// Get the local node ID.
    pub fn local_node_id(&self) -> u64 {
        self.local_node_id
    }

    /// Get all peer (node_id, addr) pairs for re-probing.
    pub async fn peer_addrs(&self) -> Vec<(u64, SocketAddr)> {
        let peers = self.peers.lock().await;
        peers.values().map(|p| (p.node_id, p.addr)).collect()
    }

    /// Get the current resolved transport for a peer.
    pub async fn get_peer_transport(&self, node_id: u64) -> Option<ResolvedTransport> {
        let peers = self.peers.lock().await;
        peers.get(&node_id).map(|p| p.transport)
    }

    /// Update the resolved transport for a peer (called by periodic re-probe).
    pub async fn update_peer_transport(&self, node_id: u64, transport: ResolvedTransport) {
        let mut peers = self.peers.lock().await;
        if let Some(peer) = peers.get_mut(&node_id) {
            peer.transport = transport;
            info!("Updated peer {} transport to {}", node_id, transport);
        }
    }

    /// Get the swarm name for authentication.
    pub fn swarm_name(&self) -> &str {
        &self.swarm_name
    }

    /// Get the swarm password for authentication.
    pub fn swarm_password(&self) -> &str {
        &self.swarm_password
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_add_and_count_peers() {
        let mesh = PeerMesh::new(0, 256, 256);
        assert_eq!(mesh.peer_count().await, 0);

        mesh.add_peer(1, "127.0.0.1:6390".parse().unwrap(), ResolvedTransport::Tcp)
            .await;
        mesh.add_peer(2, "127.0.0.1:6391".parse().unwrap(), ResolvedTransport::Tcp)
            .await;
        assert_eq!(mesh.peer_count().await, 2);
    }

    #[tokio::test]
    async fn test_remove_peer() {
        let mesh = PeerMesh::new(0, 256, 256);
        mesh.add_peer(1, "127.0.0.1:6390".parse().unwrap(), ResolvedTransport::Tcp)
            .await;
        mesh.remove_peer(1).await;
        assert_eq!(mesh.peer_count().await, 0);
    }

    #[tokio::test]
    async fn test_connected_peers() {
        let mesh = PeerMesh::new(0, 256, 256);
        mesh.add_peer(1, "127.0.0.1:6390".parse().unwrap(), ResolvedTransport::Tcp)
            .await;
        mesh.add_peer(2, "127.0.0.1:6391".parse().unwrap(), ResolvedTransport::Tcp)
            .await;

        assert_eq!(mesh.connected_peers().await.len(), 0);

        mesh.set_connected(1, true).await;
        assert_eq!(mesh.connected_peers().await, vec![1]);
    }

    #[tokio::test]
    async fn test_broadcast_result_quorum() {
        let result = BroadcastResult {
            responses: vec![
                (
                    1,
                    SyncMessage::SyncAck {
                        key: "k".into(),
                        commit_ts: 0,
                        origin: 0,
                    },
                ),
                (
                    2,
                    SyncMessage::SyncAck {
                        key: "k".into(),
                        commit_ts: 0,
                        origin: 0,
                    },
                ),
            ],
            unreachable: vec![3],
        };

        // Quorum of 2 met
        assert!(result.quorum_met(2));
        // Quorum of 3 not met
        assert!(!result.quorum_met(3));
        // Quorum of 0 (all) not met (one unreachable)
        assert!(!result.quorum_met(0));
    }
}
