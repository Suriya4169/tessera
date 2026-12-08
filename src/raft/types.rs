use std::collections::BTreeMap;

use crate::env::NodeId;

pub type Term = u64;
pub type LogIndex = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    Noop,
    Put {
        key: String,
        value: String,
        session_id: u64,
        seq_num: u64,
    },
    Delete {
        key: String,
        session_id: u64,
        seq_num: u64,
    },
    AddNode {
        node_id: NodeId,
    },
    RemoveNode {
        node_id: NodeId,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LogEntry {
    pub term: Term,
    pub index: LogIndex,
    pub command: Command,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KvResponse {
    Ok,
    Value(Option<String>),
    NotLeader { leader_hint: Option<NodeId> },
    ConfigChangeInProgress,
    Error(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Snapshot {
    pub last_included_index: LogIndex,
    pub last_included_term: Term,
    pub peers: Vec<NodeId>,
    pub kv: BTreeMap<String, String>,
    pub sessions: BTreeMap<u64, (u64, KvResponse)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientOpKind {
    Put {
        key: String,
        value: String,
        session_id: u64,
        seq_num: u64,
    },
    Delete {
        key: String,
        session_id: u64,
        seq_num: u64,
    },
    Get {
        key: String,
    },
    AddNode {
        node_id: NodeId,
    },
    RemoveNode {
        node_id: NodeId,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClientRequest {
    pub op_id: u64,
    pub kind: ClientOpKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RaftRpc {
    RequestVote {
        term: Term,
        candidate_id: NodeId,
        last_log_index: LogIndex,
        last_log_term: Term,
    },
    RequestVoteResponse {
        term: Term,
        vote_granted: bool,
    },
    AppendEntries {
        term: Term,
        leader_id: NodeId,
        prev_log_index: LogIndex,
        prev_log_term: Term,
        entries: Vec<LogEntry>,
        leader_commit: LogIndex,
        heartbeat_seq: u64,
    },
    AppendEntriesResponse {
        term: Term,
        success: bool,
        match_index: LogIndex,
        conflict_term: Option<Term>,
        conflict_index: LogIndex,
        heartbeat_seq: u64,
    },
    InstallSnapshot {
        term: Term,
        leader_id: NodeId,
        snapshot: Snapshot,
    },
    InstallSnapshotResponse {
        term: Term,
        last_included_index: LogIndex,
    },
}

impl RaftRpc {
    pub fn summary(&self) -> String {
        match self {
            RaftRpc::RequestVote {
                term,
                candidate_id,
                last_log_index,
                ..
            } => format!("RV(t={term}, c=n{candidate_id}, idx={last_log_index})"),
            RaftRpc::RequestVoteResponse { term, vote_granted } => {
                format!("RVR(t={term}, ok={vote_granted})")
            }
            RaftRpc::AppendEntries {
                term,
                prev_log_index,
                entries,
                leader_commit,
                ..
            } => format!(
                "AE(t={term}, prev={prev_log_index}, n={}, c={leader_commit})",
                entries.len()
            ),
            RaftRpc::AppendEntriesResponse {
                term,
                success,
                match_index,
                ..
            } => format!("AER(t={term}, ok={success}, m={match_index})"),
            RaftRpc::InstallSnapshot { term, snapshot, .. } => format!(
                "IS(t={term}, idx={})",
                snapshot.last_included_index
            ),
            RaftRpc::InstallSnapshotResponse {
                term,
                last_included_index,
            } => format!("ISR(t={term}, idx={last_included_index})"),
        }
    }
}
