//! Swarm sync protocol message types.
//!
//! Defines the wire-level messages exchanged between cluster nodes for
//! distributed write coordination, replication, and snapshot transfer.
//! Messages are serialized with bincode and transmitted over QUIC bidi streams.

use serde::{Deserialize, Serialize};

/// All protocol messages for swarm sync, transmitted over QUIC bidi streams.
///
/// Each message is serialized to MessagePack via `rmp_serde::to_vec_named`
/// and sent as a CleisBin frame with the corresponding command code.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum SyncMessage {
    // ========== Async tier ==========
    /// Replicate a write to peers. Sent after local commit.
    SyncWrite {
        key: String,
        /// None = delete (tombstone).
        value: Option<Vec<u8>>,
        commit_ts: u64,
        /// TTL in seconds, if any.
        ttl_seconds: Option<u64>,
        origin: u64,
        is_delete: bool,
    },
    /// Acknowledge receipt of a SyncWrite.
    SyncAck {
        key: String,
        commit_ts: u64,
        origin: u64,
    },

    // ========== Strict tier ==========
    /// Request a per-key lock.
    LockRequest {
        key: String,
        lock_ts: u64,
        holder: u64,
    },
    /// Response to a lock request.
    LockResponse {
        key: String,
        granted: bool,
        /// If denied, the timestamp of the conflicting lock.
        conflict_ts: Option<u64>,
    },

    // ========== ACID tier (2PC) ==========
    /// Phase 1: coordinator asks peers to prepare for commit.
    Prepare {
        txn_id: u64,
        writes: Vec<WriteIntent>,
        read_set: Vec<ReadEntry>,
        commit_ts: u64,
    },
    /// Phase 1 response: peer votes to commit.
    VoteCommit { txn_id: u64 },
    /// Phase 1 response: peer votes to abort.
    VoteAbort { txn_id: u64, reason: String },
    /// Phase 2: coordinator tells peers to apply the committed writes.
    DistCommit {
        txn_id: u64,
        writes: Vec<CommitEntry>,
    },
    /// Phase 2: coordinator tells peers to roll back.
    DistAbort { txn_id: u64 },
    /// Phase 2 response: peer confirms commit applied.
    CommitAck { txn_id: u64 },

    // ========== Bootstrap ==========
    /// New node requests to join the swarm.
    JoinRequest { node_id: u64, addr: String },
    /// Existing node accepts the join and provides peer list.
    JoinAccepted {
        donor_node_id: u64,
        peer_list: Vec<PeerInfo>,
    },
    /// Chunk of snapshot data during bootstrap.
    SnapshotChunk {
        shard_id: u16,
        entries: Vec<SnapshotEntry>,
    },
    /// All snapshot chunks have been sent.
    SnapshotComplete { snap_ts: u64 },

    // ========== Authentication ==========
    /// First message on a new peer connection. Must match the swarm's credentials.
    Authenticate {
        swarm_name: String,
        password: String,
    },
    /// Response to an Authenticate message.
    AuthResponse {
        success: bool,
        message: String,
    },
}

/// A write intent in a 2PC Prepare message.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WriteIntent {
    pub key: String,
    pub value: Option<Vec<u8>>,
    pub is_delete: bool,
}

/// A read-set entry for conflict detection in 2PC.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReadEntry {
    pub key: String,
    /// The timestamp at which the key was read.
    pub read_ts: u64,
}

/// A committed write entry for Phase 2 DistCommit.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CommitEntry {
    pub key: String,
    pub value: Option<Vec<u8>>,
    pub commit_ts: u64,
    pub is_delete: bool,
    pub ttl_seconds: Option<u64>,
}

/// Peer node info exchanged during join.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerInfo {
    pub node_id: u64,
    pub addr: String,
}

/// A snapshot entry for bootstrap streaming.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SnapshotEntry {
    pub key: String,
    pub value: Vec<u8>,
    pub commit_ts: u64,
}

/// Internal sync command codes (0x0080 range).
///
/// These map SyncMessage variants to CleisBin frame command codes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u16)]
pub enum SyncCommand {
    SyncWrite = 0x0080,
    SyncAck = 0x0081,
    LockRequest = 0x0082,
    LockResponse = 0x0083,
    Prepare = 0x0084,
    VoteCommit = 0x0085,
    VoteAbort = 0x0086,
    DistCommit = 0x0087,
    DistAbort = 0x0088,
    CommitAck = 0x0089,
    JoinRequest = 0x008A,
    JoinAccepted = 0x008B,
    SnapshotChunk = 0x008C,
    SnapshotComplete = 0x008D,
    Authenticate = 0x008E,
    AuthResponse = 0x008F,
}

impl SyncCommand {
    pub fn from_code(code: u16) -> Option<Self> {
        match code {
            0x0080 => Some(Self::SyncWrite),
            0x0081 => Some(Self::SyncAck),
            0x0082 => Some(Self::LockRequest),
            0x0083 => Some(Self::LockResponse),
            0x0084 => Some(Self::Prepare),
            0x0085 => Some(Self::VoteCommit),
            0x0086 => Some(Self::VoteAbort),
            0x0087 => Some(Self::DistCommit),
            0x0088 => Some(Self::DistAbort),
            0x0089 => Some(Self::CommitAck),
            0x008A => Some(Self::JoinRequest),
            0x008B => Some(Self::JoinAccepted),
            0x008C => Some(Self::SnapshotChunk),
            0x008D => Some(Self::SnapshotComplete),
            0x008E => Some(Self::Authenticate),
            0x008F => Some(Self::AuthResponse),
            _ => None,
        }
    }

    pub fn code(self) -> u16 {
        self as u16
    }
}

/// Encode a SyncMessage to MessagePack bytes.
pub fn encode_sync(msg: &SyncMessage) -> Result<Vec<u8>, String> {
    rmp_serde::to_vec_named(msg).map_err(|e| e.to_string())
}

/// Decode a SyncMessage from MessagePack bytes.
pub fn decode_sync(data: &[u8]) -> Result<SyncMessage, String> {
    rmp_serde::from_slice(data).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(msg: SyncMessage) {
        let encoded = encode_sync(&msg).unwrap();
        let decoded = decode_sync(&encoded).unwrap();
        // Compare the debug representation to verify correctness
        assert_eq!(format!("{:?}", msg), format!("{:?}", decoded));
    }

    #[test]
    fn test_sync_write_roundtrip() {
        roundtrip(SyncMessage::SyncWrite {
            key: "users:alice".into(),
            value: Some(vec![1, 2, 3]),
            commit_ts: 12345,
            ttl_seconds: Some(3600),
            origin: 1,
            is_delete: false,
        });
    }

    #[test]
    fn test_sync_write_delete_roundtrip() {
        roundtrip(SyncMessage::SyncWrite {
            key: "users:bob".into(),
            value: None,
            commit_ts: 12346,
            ttl_seconds: None,
            origin: 2,
            is_delete: true,
        });
    }

    #[test]
    fn test_sync_ack_roundtrip() {
        roundtrip(SyncMessage::SyncAck {
            key: "users:alice".into(),
            commit_ts: 12345,
            origin: 1,
        });
    }

    #[test]
    fn test_lock_request_roundtrip() {
        roundtrip(SyncMessage::LockRequest {
            key: "counter".into(),
            lock_ts: 99999,
            holder: 3,
        });
    }

    #[test]
    fn test_lock_response_granted() {
        roundtrip(SyncMessage::LockResponse {
            key: "counter".into(),
            granted: true,
            conflict_ts: None,
        });
    }

    #[test]
    fn test_lock_response_denied() {
        roundtrip(SyncMessage::LockResponse {
            key: "counter".into(),
            granted: false,
            conflict_ts: Some(100000),
        });
    }

    #[test]
    fn test_prepare_roundtrip() {
        roundtrip(SyncMessage::Prepare {
            txn_id: 42,
            writes: vec![
                WriteIntent {
                    key: "k1".into(),
                    value: Some(vec![10]),
                    is_delete: false,
                },
                WriteIntent {
                    key: "k2".into(),
                    value: None,
                    is_delete: true,
                },
            ],
            read_set: vec![ReadEntry {
                key: "k3".into(),
                read_ts: 1000,
            }],
            commit_ts: 2000,
        });
    }

    #[test]
    fn test_vote_commit_roundtrip() {
        roundtrip(SyncMessage::VoteCommit { txn_id: 42 });
    }

    #[test]
    fn test_vote_abort_roundtrip() {
        roundtrip(SyncMessage::VoteAbort {
            txn_id: 42,
            reason: "key locked by another txn".into(),
        });
    }

    #[test]
    fn test_dist_commit_roundtrip() {
        roundtrip(SyncMessage::DistCommit {
            txn_id: 42,
            writes: vec![CommitEntry {
                key: "k1".into(),
                value: Some(vec![10]),
                commit_ts: 2000,
                is_delete: false,
                ttl_seconds: None,
            }],
        });
    }

    #[test]
    fn test_dist_abort_roundtrip() {
        roundtrip(SyncMessage::DistAbort { txn_id: 42 });
    }

    #[test]
    fn test_commit_ack_roundtrip() {
        roundtrip(SyncMessage::CommitAck { txn_id: 42 });
    }

    #[test]
    fn test_join_request_roundtrip() {
        roundtrip(SyncMessage::JoinRequest {
            node_id: 5,
            addr: "192.168.1.100:6390".into(),
        });
    }

    #[test]
    fn test_snapshot_chunk_roundtrip() {
        roundtrip(SyncMessage::SnapshotChunk {
            shard_id: 7,
            entries: vec![
                SnapshotEntry {
                    key: "k1".into(),
                    value: vec![1],
                    commit_ts: 100,
                },
                SnapshotEntry {
                    key: "k2".into(),
                    value: vec![2],
                    commit_ts: 200,
                },
            ],
        });
    }

    #[test]
    fn test_snapshot_complete_roundtrip() {
        roundtrip(SyncMessage::SnapshotComplete { snap_ts: 5000 });
    }

    #[test]
    fn test_sync_command_codes() {
        assert_eq!(SyncCommand::SyncWrite.code(), 0x0080);
        assert_eq!(SyncCommand::SnapshotComplete.code(), 0x008D);
        assert_eq!(SyncCommand::from_code(0x0080), Some(SyncCommand::SyncWrite));
        assert_eq!(SyncCommand::from_code(0xFFFF), None);
    }
}
