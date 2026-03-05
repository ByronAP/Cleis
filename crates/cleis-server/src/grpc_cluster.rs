//! gRPC ClusterInternal service implementation.
//!
//! Handles internal cluster RPCs: Raft consensus (vote, append, install
//! snapshot), data replication, and shard migration. These endpoints are
//! not exposed to clients.

use crate::migration::MigrationController;
use crate::raft_loop::RaftLoop;
use cleis_admin::proto::cluster_v1::{
    AppendEntriesRequest, AppendEntriesResponse, InstallSnapshotRequest, InstallSnapshotResponse,
    ReplicateAck, ReplicateFrame, ShardBatch, TransferShardResponse, VoteRequest, VoteResponse,
    cluster_internal_server::ClusterInternal,
};
use std::sync::Arc;
use tokio_stream::StreamExt;
use tonic::{Request, Response, Status, Streaming};

/// gRPC service for inter-node cluster communication.
///
/// When Raft mode is enabled, `raft_loop` and `migration` are `Some` and RPCs
/// delegate to the real implementations. In single/swarm mode they are `None`
/// and RPCs return `Unimplemented`.
pub struct ClusterGrpcService {
    raft_loop: Option<Arc<RaftLoop>>,
    migration: Option<Arc<MigrationController>>,
}

impl Default for ClusterGrpcService {
    fn default() -> Self {
        Self::new(None, None)
    }
}

impl ClusterGrpcService {
    pub fn new(
        raft_loop: Option<Arc<RaftLoop>>,
        migration: Option<Arc<MigrationController>>,
    ) -> Self {
        ClusterGrpcService {
            raft_loop,
            migration,
        }
    }
}

#[tonic::async_trait]
impl ClusterInternal for ClusterGrpcService {
    async fn append_entries(
        &self,
        request: Request<AppendEntriesRequest>,
    ) -> Result<Response<AppendEntriesResponse>, Status> {
        let raft = self
            .raft_loop
            .as_ref()
            .ok_or_else(|| Status::unimplemented("Raft not enabled"))?;
        let resp = raft.handle_append_entries(request.into_inner()).await;
        Ok(Response::new(resp))
    }

    async fn vote(&self, request: Request<VoteRequest>) -> Result<Response<VoteResponse>, Status> {
        let raft = self
            .raft_loop
            .as_ref()
            .ok_or_else(|| Status::unimplemented("Raft not enabled"))?;
        let resp = raft.handle_vote(request.into_inner()).await;
        Ok(Response::new(resp))
    }

    async fn install_snapshot(
        &self,
        request: Request<InstallSnapshotRequest>,
    ) -> Result<Response<InstallSnapshotResponse>, Status> {
        let raft = self
            .raft_loop
            .as_ref()
            .ok_or_else(|| Status::unimplemented("Raft not enabled"))?;
        let resp = raft.handle_install_snapshot(request.into_inner()).await;
        Ok(Response::new(resp))
    }

    type ReplicateStreamStream =
        tokio_stream::wrappers::ReceiverStream<Result<ReplicateAck, Status>>;

    async fn replicate_stream(
        &self,
        _request: Request<Streaming<ReplicateFrame>>,
    ) -> Result<Response<Self::ReplicateStreamStream>, Status> {
        // Replication stream is handled separately by the SwarmController / ReplicationManager.
        // This endpoint remains for swarm mode compat; Raft mode uses log replication.
        Err(Status::unimplemented(
            "replication streaming handled by SwarmController",
        ))
    }

    async fn transfer_shard(
        &self,
        request: Request<Streaming<ShardBatch>>,
    ) -> Result<Response<TransferShardResponse>, Status> {
        let migration = self
            .migration
            .as_ref()
            .ok_or_else(|| Status::unimplemented("Migration not enabled"))?;

        let mut stream = request.into_inner();
        while let Some(batch_result) = stream.next().await {
            match batch_result {
                Ok(batch) => {
                    if !migration.ingest_batch(batch).await {
                        return Ok(Response::new(TransferShardResponse { ok: false }));
                    }
                }
                Err(e) => {
                    return Err(Status::internal(format!("Stream error: {}", e)));
                }
            }
        }

        Ok(Response::new(TransferShardResponse { ok: true }))
    }
}
