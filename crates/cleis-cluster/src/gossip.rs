//! SWIM-based gossip protocol for failure detection and membership.
//!
//! Each node periodically pings a random peer; failed probes transition the
//! peer through `Suspect` to `Dead` states. Membership changes propagate
//! via piggybacked gossip messages.

use cleis_core::NodeId;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

/// SWIM protocol member states.
#[derive(Debug, Clone, PartialEq)]
pub enum SwimState {
    Alive,
    Suspect,
    Dead,
}

/// State of a single member in the SWIM protocol.
#[derive(Debug, Clone)]
pub struct MemberState {
    pub addr: SocketAddr,
    pub state: SwimState,
    pub incarnation: u64,
    pub last_ack: Instant,
}

/// SWIM gossip message types.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum GossipMessage {
    /// Direct probe to check if a node is alive.
    Ping { sender: u64, seq: u64 },
    /// Response to a Ping.
    Ack { sender: u64, seq: u64 },
    /// Request another node to probe a target (indirect probe).
    PingReq {
        sender: u64,
        target: u64,
        target_addr: SocketAddr,
        seq: u64,
    },
    /// Announce a node as alive (with incarnation number).
    Alive { node_id: u64, incarnation: u64 },
    /// Announce a node as suspect.
    Suspect { node_id: u64, incarnation: u64 },
    /// Announce a node as dead (confirmed).
    Dead { node_id: u64, incarnation: u64 },
}

/// SWIM gossip protocol configuration.
pub struct SwimConfig {
    /// How often to probe a random member (default: 200ms).
    pub probe_interval: Duration,
    /// Time to wait for a direct Ping ACK (default: 100ms).
    pub ping_timeout: Duration,
    /// Time to wait for indirect probe results (default: 500ms).
    pub pingreq_timeout: Duration,
    /// How long a node stays Suspect before confirmed Dead (default: 2s).
    pub suspicion_timeout: Duration,
    /// Number of indirect probes to send (default: 3).
    pub k_indirect_probes: usize,
}

impl Default for SwimConfig {
    fn default() -> Self {
        SwimConfig {
            probe_interval: Duration::from_millis(200),
            ping_timeout: Duration::from_millis(100),
            pingreq_timeout: Duration::from_millis(500),
            suspicion_timeout: Duration::from_secs(2),
            k_indirect_probes: 3,
        }
    }
}

/// SWIM gossip protocol implementation for failure detection.
///
/// Runs independently of Raft on a UDP socket.
pub struct SwimGossip {
    pub node_id: NodeId,
    pub members: HashMap<NodeId, MemberState>,
    pub config: SwimConfig,
    pub seq_counter: u64,
}

impl SwimGossip {
    pub fn new(node_id: NodeId) -> Self {
        SwimGossip {
            node_id,
            members: HashMap::new(),
            config: SwimConfig::default(),
            seq_counter: 0,
        }
    }

    /// Register a new member.
    pub fn add_member(&mut self, node_id: NodeId, addr: SocketAddr) {
        self.members.insert(
            node_id,
            MemberState {
                addr,
                state: SwimState::Alive,
                incarnation: 0,
                last_ack: Instant::now(),
            },
        );
    }

    /// Mark a member as suspect if the incarnation matches.
    /// Stale incarnation numbers are rejected to prevent outdated suspicion.
    pub fn mark_suspect(&mut self, node_id: NodeId, incarnation: u64) {
        if let Some(member) = self.members.get_mut(&node_id) {
            if incarnation >= member.incarnation && member.state == SwimState::Alive {
                member.state = SwimState::Suspect;
                member.incarnation = incarnation;
            }
        }
    }

    /// Confirm a member as dead if the incarnation matches.
    /// Stale incarnation numbers are rejected.
    pub fn confirm_dead(&mut self, node_id: NodeId, incarnation: u64) {
        if let Some(member) = self.members.get_mut(&node_id) {
            if incarnation >= member.incarnation {
                member.state = SwimState::Dead;
                member.incarnation = incarnation;
            }
        }
    }

    /// Process an ACK from a member. If recovering from suspect, increment incarnation.
    pub fn process_ack(&mut self, node_id: NodeId) {
        if let Some(member) = self.members.get_mut(&node_id) {
            member.last_ack = Instant::now();
            if member.state == SwimState::Suspect {
                member.state = SwimState::Alive;
                member.incarnation += 1;
            }
        }
    }

    /// Get alive member count.
    pub fn alive_count(&self) -> usize {
        self.members
            .values()
            .filter(|m| m.state == SwimState::Alive)
            .count()
    }

    /// Get all dead members (for reporting to Raft leader).
    pub fn dead_members(&self) -> Vec<NodeId> {
        self.members
            .iter()
            .filter(|(_, m)| m.state == SwimState::Dead)
            .map(|(id, _)| *id)
            .collect()
    }

    /// Next sequence number for probes.
    pub fn next_seq(&mut self) -> u64 {
        self.seq_counter += 1;
        self.seq_counter
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_add_and_suspect() {
        let mut gossip = SwimGossip::new(NodeId(0));
        gossip.add_member(NodeId(1), "127.0.0.1:6380".parse().unwrap());
        gossip.add_member(NodeId(2), "127.0.0.1:6381".parse().unwrap());

        assert_eq!(gossip.alive_count(), 2);

        gossip.mark_suspect(NodeId(1), 0);
        assert_eq!(gossip.alive_count(), 1);

        gossip.process_ack(NodeId(1));
        assert_eq!(gossip.alive_count(), 2);
    }

    #[test]
    fn test_confirm_dead() {
        let mut gossip = SwimGossip::new(NodeId(0));
        gossip.add_member(NodeId(1), "127.0.0.1:6380".parse().unwrap());

        gossip.confirm_dead(NodeId(1), 0);
        assert_eq!(gossip.alive_count(), 0);
        assert_eq!(gossip.dead_members(), vec![NodeId(1)]);
    }
}
