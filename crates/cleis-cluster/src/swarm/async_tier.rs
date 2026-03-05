use super::*;
use crate::sync_proto::SyncMessage;
use tracing::debug;

impl SwarmController {
    // ========== Async tier ==========

    /// Fire-and-forget async sync. Broadcasts SyncWrite to all peers.
    /// Returns immediately — eventual consistency.
    pub async fn async_write(
        &self,
        key: String,
        value: Option<Vec<u8>>,
        commit_ts: u64,
        ttl_seconds: Option<u64>,
        is_delete: bool,
    ) -> SwarmResult {
        let msg = SyncMessage::SyncWrite {
            key,
            value,
            commit_ts,
            ttl_seconds,
            origin: self.node_id,
            is_delete,
        };
        self.mesh.broadcast(msg).await;
        debug!("Async sync broadcast at ts={}", commit_ts);
        SwarmResult::Ok
    }
}
