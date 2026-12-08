/// Flags for planting known Raft / storage / linearizability bugs.
/// Used in Bug-Injection Mode to prove the deterministic simulator catches each bug.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BugFlags {
    /// Bug 1: Skip fsync() on WAL and metadata writes before replying to RPCs/clients.
    pub skip_fsync: bool,
    /// Bug 2: Allow leader to commit log entries from a previous term directly by counting replicas
    /// (violates Raft Section 5.4.2 / Figure 8).
    pub commit_prev_term: bool,
    /// Bug 3: Ignore higher term in AppendEntriesResponse / RequestVoteResponse (stale leader).
    pub missing_term_check: bool,
    /// Bug 4: Serve ReadIndex linearizable reads without confirming leadership via heartbeat quorum.
    pub no_read_index_quorum: bool,
    /// Bug 5: Disable client session_id + seq_num deduplication (non-idempotent retries).
    pub non_idempotent_retry: bool,
}

impl BugFlags {
    pub fn all_names() -> &'static [&'static str] {
        &[
            "skip-fsync",
            "commit-prev-term",
            "missing-term-check",
            "no-read-index-quorum",
            "non-idempotent-retry",
        ]
    }

    pub fn from_name(name: &str) -> Option<Self> {
        let mut f = Self::default();
        match name {
            "none" => return Some(f),
            "skip-fsync" => f.skip_fsync = true,
            "commit-prev-term" => f.commit_prev_term = true,
            "missing-term-check" => f.missing_term_check = true,
            "no-read-index-quorum" => f.no_read_index_quorum = true,
            "non-idempotent-retry" => f.non_idempotent_retry = true,
            _ => return None,
        }
        Some(f)
    }

    pub fn active_label(&self) -> String {
        let mut active = Vec::new();
        if self.skip_fsync {
            active.push("skip-fsync");
        }
        if self.commit_prev_term {
            active.push("commit-prev-term");
        }
        if self.missing_term_check {
            active.push("missing-term-check");
        }
        if self.no_read_index_quorum {
            active.push("no-read-index-quorum");
        }
        if self.non_idempotent_retry {
            active.push("non-idempotent-retry");
        }
        if active.is_empty() {
            "none".to_string()
        } else {
            active.join(",")
        }
    }
}
