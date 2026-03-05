//! Raft consensus event loop for Cleis cluster metadata.
//!
//! Drives the [`RaftNode`] state machine with async timers and gRPC RPCs.
//! Leader election, heartbeat, log replication, and state machine apply
//! are all handled here. Data writes never go through Raft.

use crate::migration::MigrationController;
use cleis_admin::proto::cluster_v1::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    VoteRequest, VoteResponse, cluster_internal_client::ClusterInternalClient,
};
use cleis_core::{NodeId, ShardId};
use cleis_engine::shard_map::ShardMap;
use cleis_raft::{ClusterLogEntry, ClusterStateMachine, LogEntry, RaftNode, RaftRole};
use rand::Rng;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use tonic::transport::{Channel, Endpoint};
use tracing::{debug, info, warn};

/// Configuration for the Raft loop.
pub struct RaftConfig {
    /// Base election timeout in milliseconds (randomized within [timeout, 2*timeout]).
    pub election_timeout_ms: u64,
    /// Leader heartbeat interval in milliseconds.
    pub heartbeat_ms: u64,
}

/// Peer endpoint for gRPC cluster RPCs.
struct PeerEndpoint {
    node_id: NodeId,
    endpoint: Endpoint,
    channel: RwLock<Option<Channel>>,
}

impl PeerEndpoint {
    fn new(node_id: NodeId, addr: &str) -> Self {
        let endpoint =
            Endpoint::from_shared(format!("http://{}", addr)).expect("valid endpoint URL");
        PeerEndpoint {
            node_id,
            endpoint,
            channel: RwLock::new(None),
        }
    }

    async fn get_channel(&self) -> Result<Channel, tonic::transport::Error> {
        {
            let ch = self.channel.read().await;
            if let Some(ref c) = *ch {
                return Ok(c.clone());
            }
        }
        let mut ch = self.channel.write().await;
        if let Some(ref c) = *ch {
            return Ok(c.clone());
        }
        let c = self.endpoint.connect().await?;
        *ch = Some(c.clone());
        Ok(c)
    }
}

/// The async Raft event loop driving leader election, heartbeat, and log replication.
pub struct RaftLoop {
    /// Core Raft state (persistent + volatile).
    pub node: Arc<RwLock<RaftNode>>,
    /// Cluster metadata state machine.
    pub state_machine: Arc<RwLock<ClusterStateMachine>>,
    /// Shared shard map (ArcSwap target for apply callbacks).
    shard_map: cleis_engine::SharedShardMap,
    /// Migration controller for triggering shard transfers.
    migration: Option<Arc<MigrationController>>,
    /// This node's ID.
    node_id: NodeId,
    /// Peer endpoints for gRPC RPCs.
    peers: Vec<Arc<PeerEndpoint>>,
    /// NodeId → "host:port" for migration target resolution.
    peer_addrs: HashMap<NodeId, String>,
    /// Raft configuration.
    config: RaftConfig,
    /// Shard count from engine config.
    shard_count: u16,
}

impl RaftLoop {
    /// Create a new Raft loop.
    ///
    /// `peer_addrs` maps NodeId → "host:grpc_port" for each peer.
    pub fn new(
        node_id: NodeId,
        shard_count: u16,
        shard_map: cleis_engine::SharedShardMap,
        peer_addrs: HashMap<NodeId, String>,
        config: RaftConfig,
    ) -> Self {
        let cluster_size = peer_addrs.len() + 1; // +1 for self
        let mut raft = RaftNode::new(node_id, cluster_size);
        let mut peers = Vec::new();
        for (peer_id, addr) in &peer_addrs {
            raft.add_peer(*peer_id);
            peers.push(Arc::new(PeerEndpoint::new(*peer_id, addr)));
        }

        RaftLoop {
            node: Arc::new(RwLock::new(raft)),
            state_machine: Arc::new(RwLock::new(ClusterStateMachine::new())),
            shard_map,
            migration: None,
            node_id,
            peers,
            peer_addrs,
            config,
            shard_count,
        }
    }

    /// Set the migration controller (called after both RaftLoop and
    /// MigrationController are constructed).
    pub fn set_migration(&mut self, mc: Arc<MigrationController>) {
        self.migration = Some(mc);
    }

    /// Spawn the Raft background tasks (election timer + leader heartbeat).
    pub fn start(self: &Arc<Self>) {
        let this = Arc::clone(self);
        tokio::spawn(async move {
            this.run_loop().await;
        });
    }

    /// Main event loop: alternates between election timer and leader heartbeat.
    async fn run_loop(self: Arc<Self>) {
        loop {
            let role = {
                let node = self.node.read().await;
                node.role
            };

            match role {
                RaftRole::Follower | RaftRole::Candidate => {
                    self.run_election_timer().await;
                }
                RaftRole::Leader => {
                    self.run_heartbeat().await;
                }
            }
        }
    }

    /// Wait for election timeout, then start an election.
    async fn run_election_timer(&self) {
        let base = self.config.election_timeout_ms;
        let jitter = {
            let mut rng = rand::thread_rng();
            rng.gen_range(0..base)
        };
        let timeout = Duration::from_millis(base + jitter);

        tokio::time::sleep(timeout).await;

        // Check if we're still a follower/candidate (might have received AppendEntries)
        let should_elect = {
            let node = self.node.read().await;
            node.role == RaftRole::Follower || node.role == RaftRole::Candidate
        };

        if should_elect {
            self.start_election().await;
        }
    }

    /// Start an election: send VoteRequest to all peers.
    async fn start_election(&self) {
        let (term, last_log_index, last_log_term) = {
            let mut node = self.node.write().await;
            let term = node.start_election();
            (term, node.last_log_index(), node.last_log_term())
        };

        for peer in &self.peers {
            let req = VoteRequest {
                term,
                candidate_id: self.node_id.0,
                last_log_index,
                last_log_term,
            };

            match peer.get_channel().await {
                Ok(ch) => {
                    let mut client = ClusterInternalClient::new(ch);
                    match tokio::time::timeout(
                        Duration::from_millis(self.config.election_timeout_ms),
                        client.vote(tonic::Request::new(req)),
                    )
                    .await
                    {
                        Ok(Ok(resp)) => {
                            let resp = resp.into_inner();
                            let mut node = self.node.write().await;
                            if node.receive_vote(resp.term, resp.vote_granted) {
                                info!(node = self.node_id.0, term, "Won election");
                                self.apply_and_update_shard_map().await;
                                return;
                            }
                        }
                        Ok(Err(e)) => {
                            debug!(peer = peer.node_id.0, "Vote RPC failed: {}", e);
                        }
                        Err(_) => {
                            debug!(peer = peer.node_id.0, "Vote RPC timed out");
                        }
                    }
                }
                Err(e) => {
                    debug!(peer = peer.node_id.0, "Failed to connect: {}", e);
                }
            }
        }
    }

    /// Leader heartbeat: send AppendEntries to all peers periodically.
    async fn run_heartbeat(&self) {
        let interval = Duration::from_millis(self.config.heartbeat_ms);

        loop {
            {
                let node = self.node.read().await;
                if node.role != RaftRole::Leader {
                    return; // Stepped down
                }
            }

            // Send AppendEntries to each peer
            for peer in &self.peers {
                let (prev_index, prev_term, entries) = {
                    let node = self.node.read().await;
                    node.entries_for_peer(peer.node_id)
                };

                let (term, commit_index) = {
                    let node = self.node.read().await;
                    (node.current_term, node.commit_index)
                };

                let serialized_entries: Vec<Vec<u8>> = entries
                    .iter()
                    .map(|e| rmp_serde::to_vec(e).unwrap_or_default())
                    .collect();

                let req = AppendEntriesRequest {
                    term,
                    leader_id: self.node_id.0,
                    prev_log_index: prev_index,
                    prev_log_term: prev_term,
                    entries: serialized_entries,
                    leader_commit: commit_index,
                };

                let last_sent = prev_index + entries.len() as u64;
                let peer = Arc::clone(peer);
                let node = Arc::clone(&self.node);
                let timeout_ms = self.config.heartbeat_ms * 2;

                tokio::spawn(async move {
                    match peer.get_channel().await {
                        Ok(ch) => {
                            let mut client = ClusterInternalClient::new(ch);
                            match tokio::time::timeout(
                                Duration::from_millis(timeout_ms),
                                client.append_entries(tonic::Request::new(req)),
                            )
                            .await
                            {
                                Ok(Ok(resp)) => {
                                    let resp = resp.into_inner();
                                    let mut n = node.write().await;
                                    n.handle_append_response(
                                        peer.node_id,
                                        resp.success,
                                        resp.term,
                                        last_sent,
                                    );
                                }
                                Ok(Err(e)) => {
                                    debug!(
                                        peer = peer.node_id.0,
                                        "AppendEntries RPC failed: {}", e
                                    );
                                }
                                Err(_) => {
                                    debug!(peer = peer.node_id.0, "AppendEntries timed out");
                                }
                            }
                        }
                        Err(e) => {
                            debug!(peer = peer.node_id.0, "Connection failed: {}", e);
                        }
                    }
                });
            }

            // Apply committed entries
            self.apply_and_update_shard_map().await;

            tokio::time::sleep(interval).await;
        }
    }

    /// Apply committed Raft entries, update the SharedShardMap, and trigger
    /// shard migrations for any shards whose primary moved away from this node.
    async fn apply_and_update_shard_map(&self) {
        let applied = {
            let mut node = self.node.write().await;
            let mut sm = self.state_machine.write().await;
            node.apply_committed(&mut sm)
        };

        for entry in &applied {
            if let ClusterLogEntry::ShardMapUpdate {
                version,
                assignments,
            } = entry
            {
                // Snapshot the old shard map before swapping
                let old_map = self.shard_map.load();

                // Convert raft ShardAssignment → engine (NodeId, Vec<NodeId>) tuples
                let engine_assignments: HashMap<ShardId, (NodeId, Vec<NodeId>)> = assignments
                    .iter()
                    .map(|(&sid, sa)| (sid, (sa.primary, sa.replicas.clone())))
                    .collect();

                let new_map = ShardMap::from_assignments(
                    self.shard_count,
                    self.node_id,
                    *version,
                    engine_assignments.clone(),
                );
                self.shard_map.store(Arc::new(new_map));
                info!(version, "Updated shard map from Raft");

                // Trigger migrations for shards that moved away from this node
                if let Some(ref mc) = self.migration {
                    for (shard_id, (new_primary, _)) in &engine_assignments {
                        let was_local = old_map.is_local(*shard_id);
                        let is_local = *new_primary == self.node_id;
                        if was_local && !is_local {
                            // Shard moved away — drain to new primary
                            let target_node = *new_primary;
                            if let Some(addr) = self.peer_addrs.get(&target_node) {
                                let mc = Arc::clone(mc);
                                let sid = *shard_id;
                                let addr = addr.clone();
                                tokio::spawn(async move {
                                    if let Err(e) = mc.drain_shard(sid, target_node, &addr).await {
                                        warn!(
                                            shard = sid.0,
                                            target = target_node.0,
                                            "Shard drain failed: {}",
                                            e
                                        );
                                    }
                                });
                            }
                        }
                    }
                }
            }
        }
    }

    // ── Public API for gRPC handlers ───────────────────────────────────

    /// Handle an AppendEntries RPC from a peer (called by gRPC service).
    pub async fn handle_append_entries(&self, req: AppendEntriesRequest) -> AppendEntriesResponse {
        let entries: Vec<LogEntry> = req
            .entries
            .iter()
            .filter_map(|bytes| rmp_serde::from_slice(bytes).ok())
            .collect();

        let result = {
            let mut node = self.node.write().await;
            node.handle_append_entries(
                req.term,
                NodeId(req.leader_id),
                req.prev_log_index,
                req.prev_log_term,
                entries,
                req.leader_commit,
            )
        };

        // Apply any newly committed entries
        self.apply_and_update_shard_map().await;

        AppendEntriesResponse {
            term: result.term,
            success: result.success,
        }
    }

    /// Handle a Vote RPC from a candidate (called by gRPC service).
    pub async fn handle_vote(&self, req: VoteRequest) -> VoteResponse {
        let result = {
            let mut node = self.node.write().await;
            node.handle_vote(
                req.term,
                NodeId(req.candidate_id),
                req.last_log_index,
                req.last_log_term,
            )
        };

        VoteResponse {
            term: result.term,
            vote_granted: result.vote_granted,
        }
    }

    /// Handle an InstallSnapshot RPC (called by gRPC service).
    pub async fn handle_install_snapshot(
        &self,
        req: InstallSnapshotRequest,
    ) -> InstallSnapshotResponse {
        let term = {
            let mut node = self.node.write().await;
            let mut sm = self.state_machine.write().await;
            let result = node.handle_install_snapshot(
                req.term,
                req.last_included_index,
                req.last_included_term,
                &req.data,
                &mut sm,
            );
            // After installing snapshot, update shard map if needed
            let assignments: HashMap<ShardId, (NodeId, Vec<NodeId>)> = sm
                .shard_assignments
                .iter()
                .map(|(&sid, sa)| (sid, (sa.primary, sa.replicas.clone())))
                .collect();
            if !assignments.is_empty() {
                let new_map = ShardMap::from_assignments(
                    self.shard_count,
                    self.node_id,
                    sm.shard_version,
                    assignments,
                );
                self.shard_map.store(Arc::new(new_map));
            }
            result.term
        };

        InstallSnapshotResponse { term }
    }

    /// Propose a new cluster log entry (leader only).
    ///
    /// Returns the log index if successful, or `None` if not the leader.
    pub async fn propose(&self, entry: ClusterLogEntry) -> Option<u64> {
        let mut node = self.node.write().await;
        node.propose(entry)
    }

    /// Check if this node is currently the Raft leader.
    pub async fn is_leader(&self) -> bool {
        let node = self.node.read().await;
        node.is_leader()
    }
}
