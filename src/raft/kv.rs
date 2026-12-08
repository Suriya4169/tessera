use std::collections::BTreeMap;

use super::bugs::BugFlags;
use super::types::{Command, KvResponse};

/// Deterministic replicated key-value state machine with client session idempotency.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct KvStateMachine {
    pub store: BTreeMap<String, String>,
    /// Maps `session_id -> (highest_seq_num, cached_response)`.
    pub sessions: BTreeMap<u64, (u64, KvResponse)>,
}

impl KvStateMachine {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn get(&self, key: &str) -> Option<String> {
        self.store.get(key).cloned()
    }

    pub fn apply(&mut self, cmd: &Command, bugs: &BugFlags) -> KvResponse {
        match cmd {
            Command::Noop | Command::AddNode { .. } | Command::RemoveNode { .. } => KvResponse::Ok,
            Command::Put {
                key,
                value,
                session_id,
                seq_num,
            } => {
                if !bugs.non_idempotent_retry {
                    if let Some((last_seq, cached)) = self.sessions.get(session_id) {
                        if *seq_num <= *last_seq {
                            return cached.clone();
                        }
                    }
                }
                self.store.insert(key.clone(), value.clone());
                let resp = KvResponse::Ok;
                self.sessions.insert(*session_id, (*seq_num, resp.clone()));
                resp
            }
            Command::Delete {
                key,
                session_id,
                seq_num,
            } => {
                if !bugs.non_idempotent_retry {
                    if let Some((last_seq, cached)) = self.sessions.get(session_id) {
                        if *seq_num <= *last_seq {
                            return cached.clone();
                        }
                    }
                }
                let prev = self.store.remove(key);
                let resp = KvResponse::Value(prev);
                self.sessions.insert(*session_id, (*seq_num, resp.clone()));
                resp
            }
        }
    }
}
