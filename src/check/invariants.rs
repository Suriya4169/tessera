use std::collections::BTreeMap;

use crate::env::{Clock, Disk, NodeId, Rng};
use crate::raft::node::RaftNode;
use crate::raft::types::{Command, LogIndex, Role, Term};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvariantViolation {
    pub invariant: String,
    pub detail: String,
}

/// Continuously checks Raft safety invariants across all nodes in the simulator:
/// 1. Election Safety: at most one leader per term.
/// 2. Log Matching: same (index, term) implies identical prefix.
/// 3. Leader Completeness: committed entries appear in all future leaders' logs.
/// 4. State Machine Safety: no two nodes apply different commands at the same index.
#[derive(Debug, Default)]
pub struct InvariantMonitor {
    pub leaders_by_term: BTreeMap<Term, NodeId>,
    pub committed_entries: BTreeMap<LogIndex, (Term, Command)>,
    pub applied_entries: BTreeMap<LogIndex, (Term, Command)>,
    committed_in_term: BTreeMap<LogIndex, Term>,
}

impl InvariantMonitor {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn check<D: Disk, C: Clock, R: Rng>(
        &mut self,
        nodes: &BTreeMap<NodeId, RaftNode<D, C, R>>,
    ) -> Option<InvariantViolation> {
        // 1. Election Safety
        for (&id, node) in nodes {
            if node.crashed {
                continue;
            }
            if node.role == Role::Leader {
                if let Some(&prev_leader) = self.leaders_by_term.get(&node.current_term) {
                    if prev_leader != id {
                        return Some(InvariantViolation {
                            invariant: "ElectionSafety".into(),
                            detail: format!(
                                "two leaders elected in term {}: n{} and n{}",
                                node.current_term, prev_leader, id
                            ),
                        });
                    }
                } else {
                    self.leaders_by_term.insert(node.current_term, id);
                }
            }
        }

        // 2. Log Matching
        let node_list: Vec<(&NodeId, &RaftNode<D, C, R>)> = nodes.iter().collect();
        for i in 0..node_list.len() {
            for j in (i + 1)..node_list.len() {
                let (id_a, a) = node_list[i];
                let (id_b, b) = node_list[j];
                let start = a.snapshot_index.max(b.snapshot_index) + 1;
                let end = a.last_log_index().min(b.last_log_index());
                let mut matched_at_higher = false;
                for idx in (start..=end).rev() {
                    let ea = a.entry_at(idx);
                    let eb = b.entry_at(idx);
                    if let (Some(ea), Some(eb)) = (ea, eb) {
                        if ea.term == eb.term {
                            matched_at_higher = true;
                            if ea.command != eb.command {
                                return Some(InvariantViolation {
                                    invariant: "LogMatching".into(),
                                    detail: format!(
                                        "n{} and n{} differ in command at idx={} term={}",
                                        id_a, id_b, idx, ea.term
                                    ),
                                });
                            }
                        } else if matched_at_higher {
                            return Some(InvariantViolation {
                                invariant: "LogMatching".into(),
                                detail: format!(
                                    "n{} and n{} matched at higher index but diverge at idx={} (terms {} vs {})",
                                    id_a, id_b, idx, ea.term, eb.term
                                ),
                            });
                        }
                    }
                }
            }
        }

        // 3. Record committed & applied entries + State Machine Safety
        for (&id, node) in nodes {
            if node.crashed {
                continue;
            }
            for idx in (node.snapshot_index + 1)..=node.commit_index {
                if let Some(e) = node.entry_at(idx) {
                    if let Some((prev_t, prev_cmd)) = self.committed_entries.get(&idx) {
                        if *prev_t != e.term || *prev_cmd != e.command {
                            return Some(InvariantViolation {
                                invariant: "StateMachineSafety".into(),
                                detail: format!(
                                    "conflicting committed entry at idx={}: n{} has term={} vs recorded term={}",
                                    idx, id, e.term, prev_t
                                ),
                            });
                        }
                    } else {
                        self.committed_entries
                            .insert(idx, (e.term, e.command.clone()));
                        self.committed_in_term.insert(idx, node.current_term);
                    }
                }
            }

            for idx in (node.snapshot_index + 1)..=node.last_applied {
                if let Some(e) = node.entry_at(idx) {
                    if let Some((prev_t, prev_cmd)) = self.applied_entries.get(&idx) {
                        if *prev_t != e.term || *prev_cmd != e.command {
                            return Some(InvariantViolation {
                                invariant: "StateMachineSafety".into(),
                                detail: format!(
                                    "n{} applied conflicting entry at idx={} (term={} vs {})",
                                    id, idx, e.term, prev_t
                                ),
                            });
                        }
                    } else {
                        self.applied_entries
                            .insert(idx, (e.term, e.command.clone()));
                    }
                }
            }
        }

        // 4. Leader Completeness: every committed entry must exist in any current leader's log
        // (unless already compacted into leader's snapshot).
        for (&id, node) in nodes {
            if node.crashed || node.role != Role::Leader {
                continue;
            }

            for (&idx, (c_term, c_cmd)) in &self.committed_entries {
                let committed_in_term = self
                    .committed_in_term
                    .get(&idx)
                    .copied()
                    .unwrap_or(*c_term);
                // Leader Completeness applies to leaders elected after commitment. An older
                // leader may remain active in a partition without the newly committed entry.
                if node.current_term <= committed_in_term
                    || node.current_term < *c_term
                    || idx <= node.snapshot_index
                {
                    continue;
                }
                match node.entry_at(idx) {
                    Some(e) if e.term == *c_term && e.command == *c_cmd => {}
                    other => {
                        return Some(InvariantViolation {
                            invariant: "LeaderCompleteness".into(),
                            detail: format!(
                                "leader n{} (term={}) missing committed entry idx={} term={} (has {:?})",
                                id,
                                node.current_term,
                                idx,
                                c_term,
                                other.map(|x| x.term)
                            ),
                        });
                    }
                }
            }
        }

        None
    }
}
