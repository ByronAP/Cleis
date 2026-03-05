// Rust gRPC transport for the Cleis client.
//
// Uses `tonic` to connect to the Cleis gRPC service. Reuses the generated
// stubs from `cleis-proto`.

use bytes::Bytes;
use std::time::Duration;
use tonic::transport::{Channel, Endpoint};

use cleis_proto::cleis_v1::cleis_client::CleisClient as CleisGrpcStub;
use cleis_proto::cleis_v1::*;
use cleis_proto::admin_v1::admin_client::AdminClient as AdminGrpcStub;
use cleis_proto::admin_v1::*;

use crate::error::CleisError;

/// gRPC-backed client for the Cleis service.
pub struct GrpcClient {
    cleis: CleisGrpcStub<Channel>,
    admin: AdminGrpcStub<Channel>,
}

impl GrpcClient {
    /// Connect to a Cleis server via gRPC.
    pub async fn connect(
        endpoint: &str,
        use_tls: bool,
        timeout: Duration,
    ) -> Result<Self, CleisError> {
        let scheme = if use_tls { "https" } else { "http" };
        let url = format!("{}://{}", scheme, endpoint);

        let ep = Endpoint::from_shared(url)
            .map_err(|e| CleisError::Connection(e.to_string()))?
            .timeout(timeout)
            .connect_timeout(timeout);

        let channel = ep.connect()
            .await
            .map_err(|e| CleisError::Connection(e.to_string()))?;

        Ok(Self {
            cleis: CleisGrpcStub::new(channel.clone()),
            admin: AdminGrpcStub::new(channel),
        })
    }

    // ── KV Operations ────────────────────────────────────────────────

    /// Get the value for a key via gRPC.
    pub async fn get(&mut self, key: &str) -> Result<Option<Bytes>, CleisError> {
        let resp = self.cleis
            .get(GetRequest { key: key.to_string() })
            .await
            .map_err(grpc_err)?
            .into_inner();

        if resp.found {
            Ok(Some(Bytes::from(resp.value)))
        } else {
            Ok(None)
        }
    }

    /// Set a key-value pair via gRPC.
    pub async fn set(
        &mut self,
        key: &str,
        value: Bytes,
        ttl_seconds: u64,
        if_not_exists: bool,
    ) -> Result<bool, CleisError> {
        let ttl = if ttl_seconds > 0 { Some(ttl_seconds) } else { None };
        let resp = self.cleis
            .set(SetRequest {
                key: key.to_string(),
                value: value.to_vec(),
                ttl_seconds: ttl,
                if_not_exists,
            })
            .await
            .map_err(grpc_err)?
            .into_inner();
        Ok(resp.ok)
    }

    /// Delete a key via gRPC.
    pub async fn delete(&mut self, key: &str) -> Result<bool, CleisError> {
        let resp = self.cleis
            .delete(DeleteRequest { key: key.to_string() })
            .await
            .map_err(grpc_err)?
            .into_inner();
        Ok(resp.deleted)
    }

    /// Get multiple keys at once.
    pub async fn mget(&mut self, keys: Vec<String>) -> Result<Vec<Option<Bytes>>, CleisError> {
        let resp = self.cleis
            .m_get(MGetRequest { keys })
            .await
            .map_err(grpc_err)?
            .into_inner();

        Ok(resp.values.into_iter().map(|v| {
            if v.found { Some(Bytes::from(v.value)) } else { None }
        }).collect())
    }

    /// Set multiple key-value pairs atomically.
    pub async fn mset(&mut self, entries: Vec<(String, Bytes)>) -> Result<bool, CleisError> {
        let entries = entries.into_iter().map(|(k, v)| SetRequest {
            key: k,
            value: v.to_vec(),
            ttl_seconds: None,
            if_not_exists: false,
        }).collect();

        let resp = self.cleis
            .m_set(MSetRequest { entries })
            .await
            .map_err(grpc_err)?
            .into_inner();
        Ok(resp.ok)
    }

    // ── Transaction Operations ───────────────────────────────────────

    /// Begin a new MVCC transaction via gRPC.
    pub async fn begin(&mut self, timeout_ms: u64) -> Result<GrpcTx, CleisError> {
        let resp = self.cleis
            .txn_begin(TxnBeginRequest { timeout_ms: Some(timeout_ms) })
            .await
            .map_err(grpc_err)?
            .into_inner();
        Ok(GrpcTx { txn_id: resp.txn_id })
    }

    /// Read a key within a transaction.
    pub async fn txn_get(&mut self, txn_id: u64, key: &str) -> Result<Option<Bytes>, CleisError> {
        let resp = self.cleis
            .txn_get(TxnGetRequest { txn_id, key: key.to_string() })
            .await
            .map_err(grpc_err)?
            .into_inner();

        if resp.found {
            Ok(Some(Bytes::from(resp.value)))
        } else {
            Ok(None)
        }
    }

    /// Write a key within a transaction.
    pub async fn txn_set(
        &mut self,
        txn_id: u64,
        key: &str,
        value: Bytes,
        ttl_seconds: u64,
    ) -> Result<bool, CleisError> {
        let ttl = if ttl_seconds > 0 { Some(ttl_seconds) } else { None };
        let resp = self.cleis
            .txn_set(TxnSetRequest {
                txn_id,
                key: key.to_string(),
                value: value.to_vec(),
                ttl_seconds: ttl,
            })
            .await
            .map_err(grpc_err)?
            .into_inner();
        Ok(resp.ok)
    }

    /// Delete a key within a transaction.
    pub async fn txn_delete(&mut self, txn_id: u64, key: &str) -> Result<bool, CleisError> {
        let resp = self.cleis
            .txn_delete(TxnDeleteRequest { txn_id, key: key.to_string() })
            .await
            .map_err(grpc_err)?
            .into_inner();
        Ok(resp.deleted)
    }

    /// Commit a transaction.
    pub async fn txn_commit(&mut self, txn_id: u64) -> Result<u64, CleisError> {
        let resp = self.cleis
            .txn_commit(TxnCommitRequest { txn_id })
            .await
            .map_err(grpc_err)?
            .into_inner();
        Ok(resp.commit_ts)
    }

    /// Abort a transaction.
    pub async fn txn_abort(&mut self, txn_id: u64) -> Result<(), CleisError> {
        self.cleis
            .txn_abort(TxnAbortRequest { txn_id })
            .await
            .map_err(grpc_err)?;
        Ok(())
    }

    // ── Query Operations ─────────────────────────────────────────────

    /// Execute a CQL query via gRPC.
    pub async fn query(&mut self, cql: &str) -> Result<Vec<(String, Bytes)>, CleisError> {
        let resp = self.cleis
            .query(QueryRequest { cql: cql.to_string() })
            .await
            .map_err(grpc_err)?
            .into_inner();

        Ok(resp.rows.into_iter().map(|r| {
            (r.key, Bytes::from(r.value))
        }).collect())
    }

    // ── Admin Operations ─────────────────────────────────────────────

    /// Get node info via gRPC admin service.
    pub async fn node_info(&mut self) -> Result<NodeInfoResponse, CleisError> {
        let resp = self.admin
            .node_info(NodeInfoRequest {})
            .await
            .map_err(grpc_err)?
            .into_inner();
        Ok(resp)
    }

    /// Get cluster info via gRPC admin service.
    pub async fn cluster_info(&mut self) -> Result<ClusterInfoResponse, CleisError> {
        let resp = self.admin
            .cluster_info(ClusterInfoRequest {})
            .await
            .map_err(grpc_err)?
            .into_inner();
        Ok(resp)
    }
}

/// Handle for an active gRPC transaction.
pub struct GrpcTx {
    pub txn_id: u64,
}

fn grpc_err(e: tonic::Status) -> CleisError {
    CleisError::Grpc(e)
}
