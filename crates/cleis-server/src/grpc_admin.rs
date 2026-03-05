//! gRPC Admin service implementation.
//!
//! Handles admin RPCs: node info, cluster info, shard map, slow log,
//! snapshot triggers, and index management.

use cleis_admin::MetricsRegistry;
use cleis_engine::Engine;
use cleis_admin::proto::admin_v1::{
    ClusterInfoRequest, ClusterInfoResponse, ClusterNodeInfo, IndexInfo, IndexListRequest,
    IndexListResponse, NodeInfoRequest, NodeInfoResponse, ShardAssignment, ShardMapRequest,
    ShardMapResponse, SlowLogRequest, SlowLogResponse, TriggerSnapshotRequest,
    TriggerSnapshotResponse, admin_server::Admin,
};
use std::sync::Arc;
use std::time::Instant;
use tonic::{Request, Response, Status};

/// gRPC service implementation for admin/monitoring.
pub struct AdminGrpcService {
    engine: Arc<Engine>,
    metrics: Arc<MetricsRegistry>,
    start_time: Instant,
}

impl AdminGrpcService {
    pub fn new(engine: Arc<Engine>, metrics: Arc<MetricsRegistry>) -> Self {
        AdminGrpcService {
            engine,
            metrics,
            start_time: Instant::now(),
        }
    }
}

#[tonic::async_trait]
impl Admin for AdminGrpcService {
    async fn node_info(
        &self,
        _request: Request<NodeInfoRequest>,
    ) -> Result<Response<NodeInfoResponse>, Status> {
        let snap = self.metrics.snapshot();
        Ok(Response::new(NodeInfoResponse {
            node_id: 0,
            version: env!("CARGO_PKG_VERSION").to_string(),
            uptime_seconds: self.start_time.elapsed().as_secs(),
            connected_clients: snap.connections_active,
            used_memory_bytes: self
                .engine
                .memory_mgr
                .used_memory
                .load(std::sync::atomic::Ordering::Relaxed),
            max_memory_bytes: self.engine.memory_mgr.max_memory,
            total_keys: self.engine.shards.iter().map(|h| h.data.len() as u64).sum(),
            total_commands_processed: snap.commands_total,
        }))
    }

    async fn cluster_info(
        &self,
        _request: Request<ClusterInfoRequest>,
    ) -> Result<Response<ClusterInfoResponse>, Status> {
        // Single-node mode: just this node
        Ok(Response::new(ClusterInfoResponse {
            node_count: 1,
            shard_map_version: 0,
            nodes: vec![ClusterNodeInfo {
                node_id: 0,
                address: "localhost".to_string(),
                state: "Active".to_string(),
            }],
        }))
    }

    async fn shard_map(
        &self,
        _request: Request<ShardMapRequest>,
    ) -> Result<Response<ShardMapResponse>, Status> {
        let shard_count = self.engine.shards.len();
        let assignments: Vec<ShardAssignment> = (0..shard_count)
            .map(|i| ShardAssignment {
                shard_id: i as u32,
                primary_node: 0,
                replica_nodes: vec![],
            })
            .collect();

        Ok(Response::new(ShardMapResponse {
            version: 0,
            assignments,
        }))
    }

    async fn slow_log(
        &self,
        request: Request<SlowLogRequest>,
    ) -> Result<Response<SlowLogResponse>, Status> {
        let count = request.into_inner().count as usize;
        let entries = self
            .metrics
            .slow_log_entries(count)
            .into_iter()
            .map(|e| cleis_admin::proto::admin_v1::SlowLogEntry {
                id: e.id,
                timestamp: e.timestamp,
                duration_us: e.duration_us,
                command: e.command,
            })
            .collect();
        Ok(Response::new(SlowLogResponse { entries }))
    }

    async fn trigger_snapshot(
        &self,
        _request: Request<TriggerSnapshotRequest>,
    ) -> Result<Response<TriggerSnapshotResponse>, Status> {
        self.engine.snapshot_all();
        Ok(Response::new(TriggerSnapshotResponse { ok: true }))
    }

    async fn index_list(
        &self,
        request: Request<IndexListRequest>,
    ) -> Result<Response<IndexListResponse>, Status> {
        let req = request.into_inner();
        let indexes = self.engine.index_registry.list_indexes(&req.collection);

        let infos: Vec<IndexInfo> = indexes
            .iter()
            .map(|idx| IndexInfo {
                name: idx.name().to_string(),
                collection: req.collection.clone(),
                field_path: idx.field_path().to_string(),
                index_type: format!("{:?}", idx.index_type()),
                estimated_keys: idx.estimated_cardinality(),
            })
            .collect();

        Ok(Response::new(IndexListResponse { indexes: infos }))
    }
}
