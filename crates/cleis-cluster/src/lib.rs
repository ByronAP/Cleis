//! Swarm-mode distributed coordination for Cleis.
//!
//! Implements multi-master writes via the [`SwarmController`], SWIM-based
//! failure detection via [`SwimGossip`], point-to-point [`PeerMesh`]
//! networking, per-key [`KeyLockTable`], and [`ReplicationManager`] for
//! leader-follower replication.

pub mod gossip;
pub mod key_lock;
pub mod peer_mesh;
pub mod replication;
pub mod swarm;
pub mod sync_proto;
pub mod sync_transport;
pub mod transport_probe;

pub use gossip::{GossipMessage, MemberState, SwimConfig, SwimGossip, SwimState};
pub use key_lock::{KeyLockTable, LockEntry, LockResult};
pub use peer_mesh::{BroadcastResult, PeerConnection, PeerMesh};
pub use replication::{ReplicationFrame, ReplicationManager, ReplicationState};
pub use swarm::{ApplyWriteFn, SwarmConfig, SwarmController, SwarmResult, SwarmTier};
pub use sync_proto::{
    CommitEntry, PeerInfo, ReadEntry, SnapshotEntry, SyncCommand, SyncMessage, WriteIntent,
};
pub use sync_transport::PeerPool;
pub use transport_probe::{
    DEFAULT_REPROBE_INTERVAL, PeerTransport, ProbeResult, ResolvedTransport, start_periodic_reprobe,
};
