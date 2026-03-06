//! Core Raft node: persistent state, volatile state, and protocol handlers.
//!
//! Implements leader election (§5.2), log replication (§5.3), and log
//! consistency guarantees from the Raft consensus algorithm. This is a
//! pure state machine — no I/O, no timers. The async event loop in
//! `cleis-server::raft_loop` drives it.
//! See: Ongaro & Ousterhout, "In Search of an Understandable Consensus
//! Algorithm" (2014), sections 5.1–5.4.

use cleis_core::NodeId;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::state_machine::{ClusterLogEntry, ClusterStateMachine};

/// Raft node role in the cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RaftRole {
    /// Passive: accepts AppendEntries from leader, redirects proposals.
    Follower,
    /// Actively requesting votes to become leader.
    Candidate,
    /// Sends heartbeats, replicates log, accepts proposals.
    Leader,
}

/// A single entry in the Raft log.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LogEntry {
    /// The term when this entry was received by the leader.
    pub term: u64,
    /// The cluster log entry to apply to the state machine.
    pub entry: ClusterLogEntry,
}

/// Core Raft node state implementing the persistent and volatile state
/// described in Figure 2 of the Raft paper (Ongaro & Ousterhout 2014).
///
/// This is a pure state machine: all methods are synchronous and
/// deterministic. The async event loop calls these methods and
/// handles I/O (gRPC RPCs, timers) externally.
pub struct RaftNode {
    /// This node's identity.
    pub node_id: NodeId,

    // --- Persistent state (on stable storage before responding to RPCs) ---
    /// Latest term this node has seen (increases monotonically).
    pub current_term: u64,
    /// Candidate that received this node's vote in the current term.
    pub voted_for: Option<NodeId>,
    /// The replicated log. Index 0 is unused (1-indexed in the Raft paper).
    pub log: Vec<LogEntry>,

    // --- Volatile state (all nodes) ---
    /// Index of the highest log entry known to be committed.
    pub commit_index: u64,
    /// Index of the highest log entry applied to state machine.
    pub last_applied: u64,
    /// Current role.
    pub role: RaftRole,

    // --- Volatile state (leader only, re-initialized after election) ---
    /// For each peer: index of the next log entry to send.
    pub next_index: HashMap<NodeId, u64>,
    /// For each peer: index of the highest log entry known to be replicated.
    pub match_index: HashMap<NodeId, u64>,

    /// Number of votes received in the current election.
    votes_received: usize,
    /// Total number of nodes in the cluster (including this node).
    cluster_size: usize,
}

/// Result of handling an AppendEntries RPC.
#[derive(Debug)]
pub struct AppendEntriesResult {
    pub term: u64,
    pub success: bool,
}

/// Result of handling a Vote RPC.
#[derive(Debug)]
pub struct VoteResult {
    pub term: u64,
    pub vote_granted: bool,
}

/// Result of handling an InstallSnapshot RPC.
#[derive(Debug)]
pub struct InstallSnapshotResult {
    pub term: u64,
}

impl RaftNode {
    /// Create a new Raft node in the Follower state at term 0.
    pub fn new(node_id: NodeId, cluster_size: usize) -> Self {
        RaftNode {
            node_id,
            current_term: 0,
            voted_for: None,
            log: Vec::new(),
            commit_index: 0,
            last_applied: 0,
            role: RaftRole::Follower,
            next_index: HashMap::new(),
            match_index: HashMap::new(),
            votes_received: 0,
            cluster_size,
        }
    }

    // ── Helpers ─────────────────────────────────────────────────────────

    /// Index of the last log entry (0 if log is empty).
    pub fn last_log_index(&self) -> u64 {
        self.log.len() as u64
    }

    /// Term of the last log entry (0 if log is empty).
    pub fn last_log_term(&self) -> u64 {
        self.log.last().map(|e| e.term).unwrap_or(0)
    }

    /// Required majority count for quorum.
    fn majority(&self) -> usize {
        self.cluster_size / 2 + 1
    }

    // ── Leader election (Raft §5.2: candidate increments term, votes for self,
    //    requests votes from all peers, wins with majority) ───────────────

    /// Start an election: increment term, vote for self, become candidate.
    ///
    /// Returns the new term. The caller should send VoteRequest RPCs
    /// to all peers with this term.
    pub fn start_election(&mut self) -> u64 {
        self.current_term += 1;
        self.role = RaftRole::Candidate;
        self.voted_for = Some(self.node_id);
        self.votes_received = 1; // vote for self
        tracing::info!(
            node = self.node_id.0,
            term = self.current_term,
            "Starting election"
        );
        self.current_term
    }

    /// Record a vote grant from a peer. Returns `true` if we won the election.
    pub fn receive_vote(&mut self, from_term: u64, granted: bool) -> bool {
        if from_term > self.current_term {
            self.step_down(from_term);
            return false;
        }
        if self.role != RaftRole::Candidate || from_term != self.current_term {
            return false;
        }
        if granted {
            self.votes_received += 1;
            if self.votes_received >= self.majority() {
                self.become_leader();
                return true;
            }
        }
        false
    }

    /// Transition to leader: initialize next_index and match_index.
    fn become_leader(&mut self) {
        self.role = RaftRole::Leader;
        let last = self.last_log_index() + 1;
        self.next_index.values_mut().for_each(|v| *v = last);
        self.match_index.values_mut().for_each(|v| *v = 0);
        tracing::info!(
            node = self.node_id.0,
            term = self.current_term,
            "Became leader"
        );
    }

    /// Step down to follower (discovered a higher term).
    fn step_down(&mut self, new_term: u64) {
        self.current_term = new_term;
        self.role = RaftRole::Follower;
        self.voted_for = None;
        self.votes_received = 0;
    }

    /// Register a peer node for leader tracking.
    pub fn add_peer(&mut self, peer: NodeId) {
        let last = self.last_log_index() + 1;
        self.next_index.entry(peer).or_insert(last);
        self.match_index.entry(peer).or_insert(0);
    }

    // ── AppendEntries RPC handler (§5.3) ──────────────────────────────

    /// Handle an AppendEntries request from a leader.
    ///
    /// Implements the AppendEntries receiver rules (Raft paper, Figure 2):
    /// reject if stale term, reject if log doesn't match at prevLogIndex,
    /// delete conflicting entries, append new entries, and advance commitIndex
    /// to min(leaderCommit, last new entry). See Ongaro & Ousterhout 2014, §5.3.
    pub fn handle_append_entries(
        &mut self,
        leader_term: u64,
        _leader_id: NodeId,
        prev_log_index: u64,
        prev_log_term: u64,
        entries: Vec<LogEntry>,
        leader_commit: u64,
    ) -> AppendEntriesResult {
        // Rule 1: Reply false if term < currentTerm
        if leader_term < self.current_term {
            return AppendEntriesResult {
                term: self.current_term,
                success: false,
            };
        }

        // Recognize the leader: step down if needed
        if leader_term > self.current_term || self.role != RaftRole::Follower {
            self.step_down(leader_term);
        }

        // Rule 2: Reply false if log doesn't contain an entry at prevLogIndex
        // whose term matches prevLogTerm
        if prev_log_index > 0 {
            let idx = prev_log_index as usize;
            if idx > self.log.len() {
                return AppendEntriesResult {
                    term: self.current_term,
                    success: false,
                };
            }
            if self.log[idx - 1].term != prev_log_term {
                // Rule 3: Delete conflicting entries
                self.log.truncate(idx - 1);
                return AppendEntriesResult {
                    term: self.current_term,
                    success: false,
                };
            }
        }

        // Rule 4: Append any new entries not already in the log
        let start = prev_log_index as usize;
        for (i, entry) in entries.into_iter().enumerate() {
            let target = start + i;
            if target < self.log.len() {
                if self.log[target].term != entry.term {
                    self.log.truncate(target);
                    self.log.push(entry);
                }
                // else: already have this entry, skip
            } else {
                self.log.push(entry);
            }
        }

        // Rule 5: Update commitIndex
        if leader_commit > self.commit_index {
            self.commit_index = leader_commit.min(self.last_log_index());
        }

        AppendEntriesResult {
            term: self.current_term,
            success: true,
        }
    }

    // ── Vote RPC handler (§5.2 election + §5.4 safety) ────────────────

    /// Handle a RequestVote RPC from a candidate.
    ///
    /// Grant vote only if: (1) candidate's term >= ours, (2) we haven't voted
    /// for someone else this term, and (3) candidate's log is at least as
    /// up-to-date as ours (last term wins, then last index breaks ties).
    /// See Ongaro & Ousterhout 2014, §5.2 and §5.4.1.
    pub fn handle_vote(
        &mut self,
        candidate_term: u64,
        candidate_id: NodeId,
        last_log_index: u64,
        last_log_term: u64,
    ) -> VoteResult {
        // Step down if candidate has a higher term
        if candidate_term > self.current_term {
            self.step_down(candidate_term);
        }

        // Reject if candidate's term is stale
        if candidate_term < self.current_term {
            return VoteResult {
                term: self.current_term,
                vote_granted: false,
            };
        }

        // Grant vote if we haven't voted this term (or already voted for this candidate)
        // AND candidate's log is at least as up-to-date as ours (election restriction, §5.4.1)
        let can_vote = self.voted_for.is_none() || self.voted_for == Some(candidate_id);
        let log_ok = last_log_term > self.last_log_term()
            || (last_log_term == self.last_log_term() && last_log_index >= self.last_log_index());

        if can_vote && log_ok {
            self.voted_for = Some(candidate_id);
            VoteResult {
                term: self.current_term,
                vote_granted: true,
            }
        } else {
            VoteResult {
                term: self.current_term,
                vote_granted: false,
            }
        }
    }

    // ── Install Snapshot handler ────────────────────────────────────────

    /// Handle an InstallSnapshot RPC (Raft paper §7: log compaction).
    ///
    /// When a follower is too far behind, the leader sends its full state
    /// machine snapshot instead of individual log entries. Simplified: the
    /// full snapshot is in a single message (no chunking).
    /// Returns the current term so the leader can update itself.
    pub fn handle_install_snapshot(
        &mut self,
        leader_term: u64,
        last_included_index: u64,
        last_included_term: u64,
        snapshot_data: &[u8],
        state_machine: &mut ClusterStateMachine,
    ) -> InstallSnapshotResult {
        if leader_term < self.current_term {
            return InstallSnapshotResult {
                term: self.current_term,
            };
        }

        if leader_term > self.current_term || self.role != RaftRole::Follower {
            self.step_down(leader_term);
        }

        // Discard the entire log and replace with the snapshot
        self.log.clear();

        // Deserialize and apply the snapshot to the state machine
        if let Ok(sm) = rmp_serde::from_slice::<SnapshotPayload>(snapshot_data) {
            *state_machine = sm.state_machine;
            self.last_applied = last_included_index;
            self.commit_index = last_included_index;
            tracing::info!(
                node = self.node_id.0,
                last_included_index,
                last_included_term,
                "Installed snapshot"
            );
        } else {
            tracing::warn!(
                node = self.node_id.0,
                "Failed to deserialize snapshot payload"
            );
        }

        InstallSnapshotResult {
            term: self.current_term,
        }
    }

    // ── Leader operations ──────────────────────────────────────────────

    /// Append a new entry to the leader's log. Returns the log index.
    ///
    /// Only callable when this node is the leader.
    pub fn propose(&mut self, entry: ClusterLogEntry) -> Option<u64> {
        if self.role != RaftRole::Leader {
            return None;
        }
        self.log.push(LogEntry {
            term: self.current_term,
            entry,
        });
        let idx = self.last_log_index();
        // Leader's own match_index advances immediately
        self.match_index.insert(self.node_id, idx);
        Some(idx)
    }

    /// Update commit_index based on match_index quorum.
    ///
    /// Called after receiving AppendEntries responses from followers.
    /// Advances commit_index to the highest N such that a majority
    /// of `match_index[i] >= N` and `log[N].term == currentTerm`.
    pub fn try_advance_commit(&mut self) {
        if self.role != RaftRole::Leader {
            return;
        }

        // Collect all match indices (including self)
        let mut indices: Vec<u64> = self.match_index.values().copied().collect();
        indices.sort_unstable();

        // The commit index is the median (majority) value
        if indices.len() >= self.majority() {
            let median_idx = indices.len() - self.majority();
            let candidate = indices[median_idx];
            if candidate > self.commit_index {
                // A leader must not commit entries from previous terms by counting
                // replicas alone (Figure 8 scenario). Instead, it only advances
                // commitIndex when a current-term entry is replicated to a majority,
                // which indirectly commits all prior entries. See §5.4.2.
                if candidate as usize <= self.log.len()
                    && self.log[candidate as usize - 1].term == self.current_term
                {
                    self.commit_index = candidate;
                }
            }
        }
    }

    /// Process a follower's AppendEntries response (leader-side).
    ///
    /// Updates next_index and match_index for the peer.
    pub fn handle_append_response(
        &mut self,
        peer: NodeId,
        success: bool,
        response_term: u64,
        last_sent_index: u64,
    ) {
        if response_term > self.current_term {
            self.step_down(response_term);
            return;
        }
        if self.role != RaftRole::Leader {
            return;
        }

        if success {
            self.next_index.insert(peer, last_sent_index + 1);
            self.match_index.insert(peer, last_sent_index);
            self.try_advance_commit();
        } else {
            // Decrement next_index and retry
            let ni = self.next_index.entry(peer).or_insert(1);
            if *ni > 1 {
                *ni -= 1;
            }
        }
    }

    /// Apply committed but unapplied entries to the state machine.
    ///
    /// Returns the entries that were applied (for the caller to act on,
    /// e.g. updating the SharedShardMap).
    pub fn apply_committed(
        &mut self,
        state_machine: &mut ClusterStateMachine,
    ) -> Vec<ClusterLogEntry> {
        let mut applied = Vec::new();
        while self.last_applied < self.commit_index {
            self.last_applied += 1;
            let idx = self.last_applied as usize;
            if idx > 0 && idx <= self.log.len() {
                let entry = self.log[idx - 1].entry.clone();
                state_machine.apply(self.last_applied, entry.clone());
                applied.push(entry);
            }
        }
        applied
    }

    /// Build the entries slice to send to a follower starting from `next_index`.
    pub fn entries_for_peer(&self, peer: NodeId) -> (u64, u64, Vec<LogEntry>) {
        let next = *self.next_index.get(&peer).unwrap_or(&1);
        let prev_index = next - 1;
        let prev_term = if prev_index > 0 && prev_index as usize <= self.log.len() {
            self.log[prev_index as usize - 1].term
        } else {
            0
        };
        let entries: Vec<LogEntry> = self.log.iter().skip(next as usize - 1).cloned().collect();
        (prev_index, prev_term, entries)
    }

    /// Check if this node is the leader.
    pub fn is_leader(&self) -> bool {
        self.role == RaftRole::Leader
    }
}

/// Serializable snapshot payload for InstallSnapshot RPC.
#[derive(Serialize, Deserialize)]
pub struct SnapshotPayload {
    pub state_machine: ClusterStateMachine,
}

// ── Tests ──────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn make_entry(_term: u64) -> ClusterLogEntry {
        ClusterLogEntry::ConfigUpdate {
            key: "test".to_string(),
            value: "1".to_string(),
        }
    }

    #[test]
    fn test_initial_state() {
        let node = RaftNode::new(NodeId(1), 3);
        assert_eq!(node.role, RaftRole::Follower);
        assert_eq!(node.current_term, 0);
        assert!(node.voted_for.is_none());
        assert_eq!(node.last_log_index(), 0);
        assert_eq!(node.last_log_term(), 0);
    }

    #[test]
    fn test_start_election() {
        let mut node = RaftNode::new(NodeId(1), 3);
        let term = node.start_election();
        assert_eq!(term, 1);
        assert_eq!(node.role, RaftRole::Candidate);
        assert_eq!(node.voted_for, Some(NodeId(1)));
        assert_eq!(node.votes_received, 1);
    }

    #[test]
    fn test_vote_granted_wins_election() {
        let mut node = RaftNode::new(NodeId(1), 3);
        node.add_peer(NodeId(2));
        node.add_peer(NodeId(3));
        node.start_election();
        // cluster_size=3, majority=2, votes_received=1 (self)
        // First external vote: votes_received=2 >= majority(2) → wins!
        assert!(node.receive_vote(1, true));
        assert_eq!(node.role, RaftRole::Leader);
    }

    #[test]
    fn test_vote_granted_exact_majority() {
        let mut node = RaftNode::new(NodeId(1), 3);
        node.add_peer(NodeId(2));
        node.add_peer(NodeId(3));
        node.start_election(); // votes_received = 1 (self)
        // One more vote reaches majority (2 of 3)
        let won = node.receive_vote(1, true);
        assert!(won);
        assert_eq!(node.role, RaftRole::Leader);
    }

    #[test]
    fn test_vote_rejected_stale_term() {
        let mut node = RaftNode::new(NodeId(1), 3);
        node.current_term = 5;
        let result = node.handle_vote(3, NodeId(2), 0, 0);
        assert!(!result.vote_granted);
        assert_eq!(result.term, 5);
    }

    #[test]
    fn test_vote_granted_higher_term() {
        let mut node = RaftNode::new(NodeId(1), 3);
        node.current_term = 1;
        let result = node.handle_vote(2, NodeId(2), 0, 0);
        assert!(result.vote_granted);
        assert_eq!(node.current_term, 2);
        assert_eq!(node.voted_for, Some(NodeId(2)));
    }

    #[test]
    fn test_vote_rejected_already_voted() {
        let mut node = RaftNode::new(NodeId(1), 3);
        node.current_term = 2;
        node.voted_for = Some(NodeId(3));
        let result = node.handle_vote(2, NodeId(2), 0, 0);
        assert!(!result.vote_granted);
    }

    #[test]
    fn test_append_entries_success() {
        let mut node = RaftNode::new(NodeId(1), 3);
        let entries = vec![
            LogEntry {
                term: 1,
                entry: make_entry(1),
            },
            LogEntry {
                term: 1,
                entry: make_entry(1),
            },
        ];
        let result = node.handle_append_entries(1, NodeId(2), 0, 0, entries, 0);
        assert!(result.success);
        assert_eq!(node.log.len(), 2);
        assert_eq!(node.role, RaftRole::Follower);
    }

    #[test]
    fn test_append_entries_stale_term() {
        let mut node = RaftNode::new(NodeId(1), 3);
        node.current_term = 5;
        let result = node.handle_append_entries(3, NodeId(2), 0, 0, vec![], 0);
        assert!(!result.success);
        assert_eq!(result.term, 5);
    }

    #[test]
    fn test_append_entries_missing_prev() {
        let mut node = RaftNode::new(NodeId(1), 3);
        // prev_log_index=5 but log is empty → fail
        let result = node.handle_append_entries(1, NodeId(2), 5, 1, vec![], 0);
        assert!(!result.success);
    }

    #[test]
    fn test_append_entries_wrong_prev_term() {
        let mut node = RaftNode::new(NodeId(1), 3);
        node.log.push(LogEntry {
            term: 1,
            entry: make_entry(1),
        });
        // prev_log_index=1, prev_log_term=2 but actual term is 1 → conflict
        let result = node.handle_append_entries(2, NodeId(2), 1, 2, vec![], 0);
        assert!(!result.success);
    }

    #[test]
    fn test_append_entries_updates_commit() {
        let mut node = RaftNode::new(NodeId(1), 3);
        let entries = vec![LogEntry {
            term: 1,
            entry: make_entry(1),
        }];
        node.handle_append_entries(1, NodeId(2), 0, 0, entries, 1);
        assert_eq!(node.commit_index, 1);
    }

    #[test]
    fn test_propose_as_leader() {
        let mut node = RaftNode::new(NodeId(1), 3);
        node.current_term = 1;
        node.role = RaftRole::Leader;
        let idx = node.propose(make_entry(1));
        assert_eq!(idx, Some(1));
        assert_eq!(node.log.len(), 1);
        assert_eq!(node.log[0].term, 1);
    }

    #[test]
    fn test_propose_as_follower() {
        let mut node = RaftNode::new(NodeId(1), 3);
        assert!(node.propose(make_entry(1)).is_none());
    }

    #[test]
    fn test_apply_committed() {
        let mut node = RaftNode::new(NodeId(1), 3);
        node.log.push(LogEntry {
            term: 1,
            entry: ClusterLogEntry::ConfigUpdate {
                key: "replication_factor".to_string(),
                value: "3".to_string(),
            },
        });
        node.commit_index = 1;
        let mut sm = ClusterStateMachine::new();
        let applied = node.apply_committed(&mut sm);
        assert_eq!(applied.len(), 1);
        assert_eq!(node.last_applied, 1);
        assert_eq!(sm.config.replication_factor, 3);
    }

    #[test]
    fn test_step_down_on_higher_term() {
        let mut node = RaftNode::new(NodeId(1), 3);
        node.start_election();
        assert_eq!(node.role, RaftRole::Candidate);
        // Receive AppendEntries with higher term → step down
        node.handle_append_entries(5, NodeId(2), 0, 0, vec![], 0);
        assert_eq!(node.role, RaftRole::Follower);
        assert_eq!(node.current_term, 5);
    }

    #[test]
    fn test_try_advance_commit() {
        let mut node = RaftNode::new(NodeId(1), 3);
        node.current_term = 1;
        node.role = RaftRole::Leader;
        node.log.push(LogEntry {
            term: 1,
            entry: make_entry(1),
        });
        node.add_peer(NodeId(2));
        node.add_peer(NodeId(3));
        // Leader's match_index for self
        node.match_index.insert(NodeId(1), 1);
        // One follower replicated
        node.match_index.insert(NodeId(2), 1);
        node.match_index.insert(NodeId(3), 0);
        node.try_advance_commit();
        // Majority (2 of 3) have match_index >= 1 → commit
        assert_eq!(node.commit_index, 1);
    }

    #[test]
    fn test_entries_for_peer() {
        let mut node = RaftNode::new(NodeId(1), 3);
        node.add_peer(NodeId(2));
        node.log.push(LogEntry {
            term: 1,
            entry: make_entry(1),
        });
        node.log.push(LogEntry {
            term: 1,
            entry: make_entry(1),
        });

        // next_index was set when peer was added (to 1 since log was empty then)
        let (prev_idx, prev_term, entries) = node.entries_for_peer(NodeId(2));
        assert_eq!(prev_idx, 0);
        assert_eq!(prev_term, 0);
        assert_eq!(entries.len(), 2);
    }
}
