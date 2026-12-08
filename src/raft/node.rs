use std::collections::{BTreeMap, BTreeSet};

use crate::env::{Clock, Disk, Network, NodeId, Rng, SimTime};

use super::bugs::BugFlags;
use super::kv::KvStateMachine;
use super::net_codec::{decode_rpc, encode_rpc};
use super::storage::RaftStorage;
use super::types::{
    ClientOpKind, ClientRequest, Command, KvResponse, LogEntry, LogIndex, RaftRpc, Role, Snapshot,
    Term,
};

pub const ELECTION_TIMEOUT_MIN_NS: u64 = 150_000_000; // 150 ms
pub const ELECTION_TIMEOUT_MAX_NS: u64 = 300_000_000; // 300 ms
pub const HEARTBEAT_INTERVAL_NS: u64 = 45_000_000; // 45 ms
pub const DEFAULT_SNAPSHOT_THRESHOLD: u64 = 50;

#[derive(Debug, Clone)]
pub struct PendingWrite {
    pub op_id: u64,
    pub index: LogIndex,
    pub term: Term,
}

#[derive(Debug, Clone)]
pub struct PendingRead {
    pub op_id: u64,
    pub key: String,
    pub read_index: LogIndex,
    pub min_hb_seq: u64,
    pub acks: BTreeSet<NodeId>,
}

/// Completed client operation ready for delivery to caller / history recorder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientCompletion {
    pub op_id: u64,
    pub response: KvResponse,
}

/// Event-driven Raft consensus + KV state machine.
/// Runs identically inside the discrete-event simulator and over real TCP/Disk.
pub struct RaftNode<D: Disk, C: Clock, R: Rng> {
    pub id: NodeId,
    pub initial_peers: Vec<NodeId>,
    pub peers: Vec<NodeId>,
    pub storage: RaftStorage<D>,
    pub clock: C,
    pub rng: R,
    pub bugs: BugFlags,

    // Persistent state (mirrored from disk)
    pub current_term: Term,
    pub voted_for: Option<NodeId>,
    pub log: Vec<LogEntry>,
    pub snapshot_index: LogIndex,
    pub snapshot_term: Term,
    pub snapshot_peers: Vec<NodeId>,

    // Volatile state
    pub role: Role,
    pub leader_id: Option<NodeId>,
    pub commit_index: LogIndex,
    pub last_applied: LogIndex,
    pub kv: KvStateMachine,

    // Leader state
    pub next_index: BTreeMap<NodeId, LogIndex>,
    pub match_index: BTreeMap<NodeId, LogIndex>,
    pub votes_received: BTreeSet<NodeId>,
    pub leader_noop_index: LogIndex,
    pub next_hb_seq: u64,
    pub peer_hb_seq: BTreeMap<NodeId, u64>,

    // Timers (driven via `clock.now_ns()`)
    pub election_deadline_ns: SimTime,
    pub heartbeat_deadline_ns: SimTime,

    // Client tracking
    pub pending_writes: Vec<PendingWrite>,
    pub pending_reads: Vec<PendingRead>,
    pub completions: Vec<ClientCompletion>,

    pub snapshot_threshold: u64,
    pub crashed: bool,
}

impl<D: Disk, C: Clock, R: Rng> RaftNode<D, C, R> {
    pub fn new(
        id: NodeId,
        peers: Vec<NodeId>,
        disk: D,
        clock: C,
        rng: R,
        bugs: BugFlags,
    ) -> Self {
        let mut node = Self {
            id,
            initial_peers: peers.clone(),
            peers: peers.clone(),
            storage: RaftStorage::new(disk),
            clock,
            rng,
            bugs,
            current_term: 0,
            voted_for: None,
            log: Vec::new(),
            snapshot_index: 0,
            snapshot_term: 0,
            snapshot_peers: peers,
            role: Role::Follower,
            leader_id: None,
            commit_index: 0,
            last_applied: 0,
            kv: KvStateMachine::new(),
            next_index: BTreeMap::new(),
            match_index: BTreeMap::new(),
            votes_received: BTreeSet::new(),
            leader_noop_index: 0,
            next_hb_seq: 1,
            peer_hb_seq: BTreeMap::new(),
            election_deadline_ns: 0,
            heartbeat_deadline_ns: 0,
            pending_writes: Vec::new(),
            pending_reads: Vec::new(),
            completions: Vec::new(),
            snapshot_threshold: DEFAULT_SNAPSHOT_THRESHOLD,
            crashed: false,
        };
        node.recover();
        node
    }

    pub fn recover(&mut self) {
        self.crashed = false;
        self.role = Role::Follower;
        self.leader_id = None;
        self.votes_received.clear();
        self.next_index.clear();
        self.match_index.clear();
        self.pending_writes.clear();
        self.pending_reads.clear();
        self.peer_hb_seq.clear();

        if let Ok(state) = self.storage.load() {
            self.current_term = state.current_term;
            self.voted_for = state.voted_for;
            self.log = state.entries;
            if let Some(snap) = state.snapshot {
                self.snapshot_index = snap.last_included_index;
                self.snapshot_term = snap.last_included_term;
                self.snapshot_peers = snap.peers.clone();
                self.kv.store = snap.kv;
                self.kv.sessions = snap.sessions;
                self.commit_index = self.snapshot_index;
                self.last_applied = self.snapshot_index;
            } else {
                self.snapshot_index = 0;
                self.snapshot_term = 0;
                self.snapshot_peers = self.initial_peers.clone();
                self.kv = KvStateMachine::new();
                self.commit_index = 0;
                self.last_applied = 0;
            }
        }
        self.recompute_peers();
        self.reset_election_deadline();
    }

    pub fn last_log_index(&self) -> LogIndex {
        self.snapshot_index + self.log.len() as u64
    }

    pub fn term_at(&self, index: LogIndex) -> Option<Term> {
        if index == 0 {
            return Some(0);
        }
        if index == self.snapshot_index {
            return Some(self.snapshot_term);
        }
        if index > self.snapshot_index {
            let offset = (index - self.snapshot_index - 1) as usize;
            self.log.get(offset).map(|e| e.term)
        } else {
            None
        }
    }

    pub fn last_log_term(&self) -> Term {
        self.term_at(self.last_log_index())
            .unwrap_or(self.snapshot_term)
    }

    pub fn entry_at(&self, index: LogIndex) -> Option<&LogEntry> {
        if index <= self.snapshot_index {
            return None;
        }
        let offset = (index - self.snapshot_index - 1) as usize;
        self.log.get(offset)
    }

    fn quorum(n: usize) -> usize {
        (n / 2) + 1
    }

    fn recompute_peers(&mut self) {
        let mut set: BTreeSet<NodeId> = self.snapshot_peers.iter().copied().collect();
        for e in &self.log {
            match e.command {
                Command::AddNode { node_id } => {
                    set.insert(node_id);
                }
                Command::RemoveNode { node_id } => {
                    set.remove(&node_id);
                }
                _ => {}
            }
        }
        self.peers = set.into_iter().collect();
    }

    fn reset_election_deadline(&mut self) {
        let now = self.clock.now_ns();
        let timeout = self
            .rng
            .gen_range(ELECTION_TIMEOUT_MIN_NS, ELECTION_TIMEOUT_MAX_NS + 1);
        self.election_deadline_ns = now.saturating_add(timeout);
    }

    fn step_down(&mut self, new_term: Term) {
        self.current_term = new_term;
        self.voted_for = None;
        self.role = Role::Follower;
        self.leader_id = None;
        self.votes_received.clear();
        let _ = self
            .storage
            .save_meta(self.current_term, self.voted_for, &self.bugs);

        // Fail any pending client operations because we lost leadership.
        let hint = self.leader_id;
        for pw in self.pending_writes.drain(..) {
            self.completions.push(ClientCompletion {
                op_id: pw.op_id,
                response: KvResponse::NotLeader { leader_hint: hint },
            });
        }
        for pr in self.pending_reads.drain(..) {
            self.completions.push(ClientCompletion {
                op_id: pr.op_id,
                response: KvResponse::NotLeader { leader_hint: hint },
            });
        }
    }

    /// Periodic tick driven by virtual or real clock.
    pub fn tick<N: Network>(&mut self, net: &N) {
        if self.crashed {
            return;
        }
        let now = self.clock.now_ns();
        match self.role {
            Role::Follower | Role::Candidate => {
                if now >= self.election_deadline_ns {
                    self.start_election(net);
                }
            }
            Role::Leader => {
                if now >= self.heartbeat_deadline_ns {
                    self.heartbeat_deadline_ns = now.saturating_add(HEARTBEAT_INTERVAL_NS);
                    self.send_append_entries_to_all(net);
                }
            }
        }
    }

    pub fn start_election<N: Network>(&mut self, net: &N) {
        if !self.peers.contains(&self.id) {
            self.reset_election_deadline();
            return;
        }
        self.current_term += 1;
        self.role = Role::Candidate;
        self.leader_id = None;
        self.voted_for = Some(self.id);
        self.votes_received.clear();
        self.votes_received.insert(self.id);
        let _ = self
            .storage
            .save_meta(self.current_term, self.voted_for, &self.bugs);
        self.reset_election_deadline();

        if self.votes_received.len() >= Self::quorum(self.peers.len()) {
            self.become_leader(net);
            return;
        }

        let rpc = RaftRpc::RequestVote {
            term: self.current_term,
            candidate_id: self.id,
            last_log_index: self.last_log_index(),
            last_log_term: self.last_log_term(),
        };
        let payload = encode_rpc(&rpc);
        net.broadcast(self.id, &self.peers, payload);
    }

    fn become_leader<N: Network>(&mut self, net: &N) {
        self.role = Role::Leader;
        self.leader_id = Some(self.id);
        let next = self.last_log_index() + 1;
        self.next_index.clear();
        self.match_index.clear();
        for &p in &self.peers {
            if p != self.id {
                self.next_index.insert(p, next);
                self.match_index.insert(p, 0);
            }
        }
        self.match_index.insert(self.id, self.last_log_index());

        // Append a Noop entry in the current term (Raft §5.4.2 & ReadIndex barrier).
        let noop_idx = self.last_log_index() + 1;
        let entry = LogEntry {
            term: self.current_term,
            index: noop_idx,
            command: Command::Noop,
        };
        self.log.push(entry.clone());
        let _ = self.storage.append_entries(&[entry], &self.bugs);
        self.leader_noop_index = noop_idx;
        self.match_index.insert(self.id, noop_idx);

        self.heartbeat_deadline_ns = self.clock.now_ns().saturating_add(HEARTBEAT_INTERVAL_NS);
        self.advance_commit_index();
        self.send_append_entries_to_all(net);
    }

    fn send_append_entries_to_all<N: Network>(&mut self, net: &N) {
        self.next_hb_seq += 1;
        let hb_seq = self.next_hb_seq;
        let peers = self.peers.clone();
        for peer in peers {
            if peer != self.id {
                self.send_append_entries_to_peer(peer, hb_seq, net);
            }
        }
    }

    fn send_append_entries_to_peer<N: Network>(&self, peer: NodeId, hb_seq: u64, net: &N) {
        let next_idx = self
            .next_index
            .get(&peer)
            .copied()
            .unwrap_or_else(|| self.last_log_index() + 1);

        if next_idx <= self.snapshot_index {
            let snap = Snapshot {
                last_included_index: self.snapshot_index,
                last_included_term: self.snapshot_term,
                peers: self.snapshot_peers.clone(),
                kv: self.kv.store.clone(),
                sessions: self.kv.sessions.clone(),
            };
            let rpc = RaftRpc::InstallSnapshot {
                term: self.current_term,
                leader_id: self.id,
                snapshot: snap,
            };
            net.send(self.id, peer, encode_rpc(&rpc));
            return;
        }

        let prev_log_index = next_idx.saturating_sub(1);
        let prev_log_term = self.term_at(prev_log_index).unwrap_or(0);
        let start_offset = (next_idx - self.snapshot_index - 1) as usize;
        let entries = if start_offset < self.log.len() {
            let end_offset = (start_offset + 2).min(self.log.len());
            self.log[start_offset..end_offset].to_vec()
        } else {
            Vec::new()
        };

        let rpc = RaftRpc::AppendEntries {
            term: self.current_term,
            leader_id: self.id,
            prev_log_index,
            prev_log_term,
            entries,
            leader_commit: self.commit_index,
            heartbeat_seq: hb_seq,
        };
        net.send(self.id, peer, encode_rpc(&rpc));
    }

    pub fn on_message<N: Network>(&mut self, from: NodeId, payload: &[u8], net: &N) {
        if self.crashed {
            return;
        }
        let rpc = match decode_rpc(payload) {
            Ok(r) => r,
            Err(_) => return,
        };

        match rpc {
            RaftRpc::RequestVote {
                term,
                candidate_id,
                last_log_index,
                last_log_term,
            } => {
                if term > self.current_term {
                    self.step_down(term);
                }
                let my_last_term = self.last_log_term();
                let my_last_idx = self.last_log_index();
                let up_to_date = (last_log_term > my_last_term)
                    || (last_log_term == my_last_term && last_log_index >= my_last_idx);

                let can_vote = term == self.current_term
                    && (self.voted_for.is_none() || self.voted_for == Some(candidate_id))
                    && up_to_date;

                if can_vote {
                    self.voted_for = Some(candidate_id);
                    let _ = self
                        .storage
                        .save_meta(self.current_term, self.voted_for, &self.bugs);
                    self.reset_election_deadline();
                }

                let resp = RaftRpc::RequestVoteResponse {
                    term: self.current_term,
                    vote_granted: can_vote,
                };
                net.send(self.id, from, encode_rpc(&resp));
            }

            RaftRpc::RequestVoteResponse { term, vote_granted } => {
                if !self.bugs.missing_term_check && term > self.current_term {
                    self.step_down(term);
                    return;
                }
                if self.role == Role::Candidate && term == self.current_term && vote_granted {
                    self.votes_received.insert(from);
                    if self.votes_received.len() >= Self::quorum(self.peers.len()) {
                        self.become_leader(net);
                    }
                }
            }

            RaftRpc::AppendEntries {
                term,
                leader_id,
                prev_log_index,
                prev_log_term,
                entries,
                leader_commit,
                heartbeat_seq,
            } => {
                if term < self.current_term {
                    let resp = RaftRpc::AppendEntriesResponse {
                        term: self.current_term,
                        success: false,
                        match_index: 0,
                        conflict_term: None,
                        conflict_index: self.last_log_index() + 1,
                        heartbeat_seq,
                    };
                    net.send(self.id, from, encode_rpc(&resp));
                    return;
                }

                if term > self.current_term || self.role != Role::Follower {
                    self.step_down(term);
                }
                self.leader_id = Some(leader_id);
                self.reset_election_deadline();

                // Handle entries that overlap with an already-installed snapshot.
                let (eff_prev_idx, eff_prev_term, eff_entries) =
                    if prev_log_index < self.snapshot_index {
                        let skip = (self.snapshot_index - prev_log_index) as usize;
                        if skip >= entries.len() {
                            let resp = RaftRpc::AppendEntriesResponse {
                                term: self.current_term,
                                success: true,
                                match_index: self.last_log_index(),
                                conflict_term: None,
                                conflict_index: 0,
                                heartbeat_seq,
                            };
                            net.send(self.id, from, encode_rpc(&resp));
                            if leader_commit > self.commit_index {
                                self.commit_index = leader_commit.min(self.last_log_index());
                                self.apply_committed();
                            }
                            return;
                        }
                        (
                            self.snapshot_index,
                            self.snapshot_term,
                            entries[skip..].to_vec(),
                        )
                    } else {
                        (prev_log_index, prev_log_term, entries)
                    };

                if self.term_at(eff_prev_idx) != Some(eff_prev_term) {
                    let conflict_term = self.term_at(eff_prev_idx);
                    let conflict_index = if let Some(ct) = conflict_term {
                        let mut idx = eff_prev_idx;
                        while idx > self.snapshot_index + 1 && self.term_at(idx - 1) == Some(ct) {
                            idx -= 1;
                        }
                        idx
                    } else {
                        self.last_log_index() + 1
                    };
                    let resp = RaftRpc::AppendEntriesResponse {
                        term: self.current_term,
                        success: false,
                        match_index: 0,
                        conflict_term,
                        conflict_index,
                        heartbeat_seq,
                    };
                    net.send(self.id, from, encode_rpc(&resp));
                    return;
                }

                // Append/truncate conflicting entries.
                let mut truncated = false;
                let mut new_entries_start = eff_entries.len();
                for (i, incoming) in eff_entries.iter().enumerate() {
                    let idx = incoming.index;
                    if let Some(existing_term) = self.term_at(idx) {
                        if existing_term != incoming.term {
                            let cut = (idx - self.snapshot_index - 1) as usize;
                            self.log.truncate(cut);
                            truncated = true;
                            new_entries_start = i;
                            break;
                        }
                    } else {
                        new_entries_start = i;
                        break;
                    }
                }

                let to_append = &eff_entries[new_entries_start..];
                if truncated {
                    self.log.extend_from_slice(to_append);
                    let _ = self.storage.rewrite_wal(&self.log, &self.bugs);
                    self.recompute_peers();
                } else if !to_append.is_empty() {
                    self.log.extend_from_slice(to_append);
                    let _ = self.storage.append_entries(to_append, &self.bugs);
                    self.recompute_peers();
                }

                if leader_commit > self.commit_index {
                    self.commit_index = leader_commit.min(self.last_log_index());
                    self.apply_committed();
                }

                let resp = RaftRpc::AppendEntriesResponse {
                    term: self.current_term,
                    success: true,
                    match_index: self.last_log_index(),
                    conflict_term: None,
                    conflict_index: 0,
                    heartbeat_seq,
                };
                net.send(self.id, from, encode_rpc(&resp));
            }

            RaftRpc::AppendEntriesResponse {
                term,
                success,
                match_index,
                conflict_term,
                conflict_index,
                heartbeat_seq,
            } => {
                if !self.bugs.missing_term_check && term > self.current_term {
                    self.step_down(term);
                    return;
                }
                if self.role != Role::Leader || term != self.current_term {
                    return;
                }

                if success {
                    let prev_match = self.match_index.get(&from).copied().unwrap_or(0);
                    if match_index > prev_match {
                        self.match_index.insert(from, match_index);
                        self.next_index.insert(from, match_index + 1);
                    }
                    let prev_hb = self.peer_hb_seq.get(&from).copied().unwrap_or(0);
                    if heartbeat_seq > prev_hb {
                        self.peer_hb_seq.insert(from, heartbeat_seq);
                    }
                    self.advance_commit_index();
                    self.resolve_pending_reads(from, heartbeat_seq);
                } else {
                    // Fast log backup using conflict_term / conflict_index.
                    let mut next = conflict_index.max(1);
                    if let Some(ct) = conflict_term {
                        if let Some(last_with_ct) =
                            self.log.iter().rfind(|e| e.term == ct).map(|e| e.index)
                        {
                            next = last_with_ct + 1;
                        }
                    }
                    let cur_next = self.next_index.get(&from).copied().unwrap_or(1);
                    self.next_index.insert(from, next.min(cur_next.saturating_sub(1).max(1)));
                    self.send_append_entries_to_peer(from, self.next_hb_seq, net);
                }
            }

            RaftRpc::InstallSnapshot {
                term,
                leader_id,
                snapshot,
            } => {
                if term < self.current_term {
                    let resp = RaftRpc::InstallSnapshotResponse {
                        term: self.current_term,
                        last_included_index: self.snapshot_index,
                    };
                    net.send(self.id, from, encode_rpc(&resp));
                    return;
                }
                if term > self.current_term || self.role != Role::Follower {
                    self.step_down(term);
                }
                self.leader_id = Some(leader_id);
                self.reset_election_deadline();

                if snapshot.last_included_index > self.snapshot_index {
                    let _ = self.storage.save_snapshot(&snapshot, &self.bugs);
                    let retain_from = snapshot.last_included_index;
                    self.log.retain(|e| e.index > retain_from);
                    let _ = self.storage.rewrite_wal(&self.log, &self.bugs);

                    self.snapshot_index = snapshot.last_included_index;
                    self.snapshot_term = snapshot.last_included_term;
                    self.snapshot_peers = snapshot.peers;
                    self.kv.store = snapshot.kv;
                    self.kv.sessions = snapshot.sessions;
                    if self.commit_index < self.snapshot_index {
                        self.commit_index = self.snapshot_index;
                    }
                    if self.last_applied < self.snapshot_index {
                        self.last_applied = self.snapshot_index;
                    }
                    self.recompute_peers();
                }

                let resp = RaftRpc::InstallSnapshotResponse {
                    term: self.current_term,
                    last_included_index: self.snapshot_index,
                };
                net.send(self.id, from, encode_rpc(&resp));
            }

            RaftRpc::InstallSnapshotResponse {
                term,
                last_included_index,
            } => {
                if !self.bugs.missing_term_check && term > self.current_term {
                    self.step_down(term);
                    return;
                }
                if self.role == Role::Leader && term == self.current_term {
                    let prev_match = self.match_index.get(&from).copied().unwrap_or(0);
                    if last_included_index > prev_match {
                        self.match_index.insert(from, last_included_index);
                        self.next_index.insert(from, last_included_index + 1);
                    }
                    self.advance_commit_index();
                }
            }
        }
    }

    fn advance_commit_index(&mut self) {
        if self.role != Role::Leader {
            return;
        }
        let last = self.last_log_index();
        let quorum = Self::quorum(self.peers.len());

        for n in (self.commit_index + 1..=last).rev() {
            if !self.bugs.commit_prev_term && self.term_at(n) != Some(self.current_term) {
                continue;
            }
            let mut count = 0usize;
            for &p in &self.peers {
                let m = if p == self.id {
                    last
                } else {
                    self.match_index.get(&p).copied().unwrap_or(0)
                };
                if m >= n {
                    count += 1;
                }
            }
            if count >= quorum {
                self.commit_index = n;
                self.apply_committed();
                break;
            }
        }
    }

    fn apply_committed(&mut self) {
        while self.last_applied < self.commit_index {
            let next_idx = self.last_applied + 1;
            let entry = match self.entry_at(next_idx) {
                Some(e) => e.clone(),
                None => break,
            };
            let resp = self.kv.apply(&entry.command, &self.bugs);
            self.last_applied = next_idx;

            if let Some(pos) = self.pending_writes.iter().position(|w| w.index == next_idx) {
                let pw = self.pending_writes.remove(pos);
                self.completions.push(ClientCompletion {
                    op_id: pw.op_id,
                    response: resp,
                });
            }
        }

        self.resolve_ready_reads_on_apply();
        self.maybe_compact_log();
    }

    fn resolve_pending_reads(&mut self, from: NodeId, hb_seq: u64) {
        let quorum = Self::quorum(self.peers.len());
        let mut ready_indices = Vec::new();

        for (i, pr) in self.pending_reads.iter_mut().enumerate() {
            if hb_seq >= pr.min_hb_seq {
                pr.acks.insert(from);
            }
            if pr.acks.len() >= quorum && self.last_applied >= pr.read_index {
                ready_indices.push(i);
            }
        }

        for idx in ready_indices.into_iter().rev() {
            let pr = self.pending_reads.remove(idx);
            let val = self.kv.get(&pr.key);
            self.completions.push(ClientCompletion {
                op_id: pr.op_id,
                response: KvResponse::Value(val),
            });
        }
    }

    fn resolve_ready_reads_on_apply(&mut self) {
        let quorum = Self::quorum(self.peers.len());
        let mut ready_indices = Vec::new();
        for (i, pr) in self.pending_reads.iter().enumerate() {
            if pr.acks.len() >= quorum && self.last_applied >= pr.read_index {
                ready_indices.push(i);
            }
        }
        for idx in ready_indices.into_iter().rev() {
            let pr = self.pending_reads.remove(idx);
            let val = self.kv.get(&pr.key);
            self.completions.push(ClientCompletion {
                op_id: pr.op_id,
                response: KvResponse::Value(val),
            });
        }
    }

    fn maybe_compact_log(&mut self) {
        if self.last_applied.saturating_sub(self.snapshot_index) < self.snapshot_threshold {
            return;
        }
        let snap_idx = self.last_applied;
        let snap_term = match self.term_at(snap_idx) {
            Some(t) => t,
            None => return,
        };

        // Compute peers as of `snap_idx`
        let mut snap_peers: BTreeSet<NodeId> = self.snapshot_peers.iter().copied().collect();
        for e in &self.log {
            if e.index > snap_idx {
                break;
            }
            match e.command {
                Command::AddNode { node_id } => {
                    snap_peers.insert(node_id);
                }
                Command::RemoveNode { node_id } => {
                    snap_peers.remove(&node_id);
                }
                _ => {}
            }
        }
        let snap_peers_vec: Vec<NodeId> = snap_peers.into_iter().collect();

        let snap = Snapshot {
            last_included_index: snap_idx,
            last_included_term: snap_term,
            peers: snap_peers_vec.clone(),
            kv: self.kv.store.clone(),
            sessions: self.kv.sessions.clone(),
        };
        if self.storage.save_snapshot(&snap, &self.bugs).is_ok() {
            self.log.retain(|e| e.index > snap_idx);
            let _ = self.storage.rewrite_wal(&self.log, &self.bugs);
            self.snapshot_index = snap_idx;
            self.snapshot_term = snap_term;
            self.snapshot_peers = snap_peers_vec;
        }
    }

    /// Submit a client operation to this node.
    pub fn on_client_request<N: Network>(&mut self, req: ClientRequest, net: &N) {
        if self.crashed {
            return;
        }
        if self.role != Role::Leader {
            self.completions.push(ClientCompletion {
                op_id: req.op_id,
                response: KvResponse::NotLeader {
                    leader_hint: self.leader_id,
                },
            });
            return;
        }

        match req.kind {
            ClientOpKind::Get { key } => {
                if self.bugs.no_read_index_quorum {
                    let val = self.kv.get(&key);
                    self.completions.push(ClientCompletion {
                        op_id: req.op_id,
                        response: KvResponse::Value(val),
                    });
                    return;
                }
                let read_index = self.commit_index.max(self.leader_noop_index);
                let mut acks = BTreeSet::new();
                acks.insert(self.id);
                let quorum = Self::quorum(self.peers.len());
                if acks.len() >= quorum && self.last_applied >= read_index {
                    let val = self.kv.get(&key);
                    self.completions.push(ClientCompletion {
                        op_id: req.op_id,
                        response: KvResponse::Value(val),
                    });
                    return;
                }
                let min_hb_seq = self.next_hb_seq + 1;
                self.pending_reads.push(PendingRead {
                    op_id: req.op_id,
                    key,
                    read_index,
                    min_hb_seq,
                    acks,
                });
                self.send_append_entries_to_all(net);
            }
            ClientOpKind::AddNode { node_id } | ClientOpKind::RemoveNode { node_id } => {
                // Single-server membership change: allow at most one uncommitted config change.
                let has_uncommitted_conf = self.log.iter().any(|e| {
                    e.index > self.commit_index
                        && matches!(
                            e.command,
                            Command::AddNode { .. } | Command::RemoveNode { .. }
                        )
                });
                if has_uncommitted_conf {
                    self.completions.push(ClientCompletion {
                        op_id: req.op_id,
                        response: KvResponse::ConfigChangeInProgress,
                    });
                    return;
                }
                let cmd = match req.kind {
                    ClientOpKind::AddNode { .. } => Command::AddNode { node_id },
                    _ => Command::RemoveNode { node_id },
                };
                self.propose_command(req.op_id, cmd, net);
            }
            ClientOpKind::Put {
                key,
                value,
                session_id,
                seq_num,
            } => {
                self.propose_command(
                    req.op_id,
                    Command::Put {
                        key,
                        value,
                        session_id,
                        seq_num,
                    },
                    net,
                );
            }
            ClientOpKind::Delete {
                key,
                session_id,
                seq_num,
            } => {
                self.propose_command(
                    req.op_id,
                    Command::Delete {
                        key,
                        session_id,
                        seq_num,
                    },
                    net,
                );
            }
        }
    }

    fn propose_command<N: Network>(&mut self, op_id: u64, command: Command, net: &N) {
        let index = self.last_log_index() + 1;
        let entry = LogEntry {
            term: self.current_term,
            index,
            command,
        };
        self.log.push(entry.clone());
        let _ = self.storage.append_entries(&[entry], &self.bugs);
        self.recompute_peers();

        // Ensure new peer has next_index/match_index initialized
        for &p in &self.peers {
            if p != self.id {
                self.next_index.entry(p).or_insert(index + 1);
                self.match_index.entry(p).or_insert(0);
            }
        }
        self.match_index.insert(self.id, index);

        self.pending_writes.push(PendingWrite {
            op_id,
            index,
            term: self.current_term,
        });
        self.advance_commit_index();
        self.send_append_entries_to_all(net);
    }

    pub fn drain_completions(&mut self) -> Vec<ClientCompletion> {
        std::mem::take(&mut self.completions)
    }

    pub fn state_summary(&self) -> String {
        format!(
            "n{} role={:?} term={} commit={} applied={} last_idx={} kv_len={}",
            self.id,
            self.role,
            self.current_term,
            self.commit_index,
            self.last_applied,
            self.last_log_index(),
            self.kv.store.len()
        )
    }
}
