use std::collections::{BTreeMap, BTreeSet};

use super::history::{HistoryEntry, OpKind, OpOutput};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LinearizabilityResult {
    Linearizable,
    NonLinearizable { key: String, detail: String },
}

impl LinearizabilityResult {
    pub fn is_ok(&self) -> bool {
        matches!(self, LinearizabilityResult::Linearizable)
    }
}

#[derive(Debug, Clone)]
struct Endpoint {
    time: u64,
    is_return: bool,
    op_idx: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct BitMask {
    words: Vec<u64>,
}

impl BitMask {
    fn new(n_bits: usize) -> Self {
        let n_words = (n_bits + 63) / 64;
        Self {
            words: vec![0; n_words],
        }
    }

    #[inline]
    fn get(&self, idx: usize) -> bool {
        (self.words[idx / 64] & (1u64 << (idx % 64))) != 0
    }

    #[inline]
    fn set(&mut self, idx: usize) {
        self.words[idx / 64] |= 1u64 << (idx % 64);
    }

    #[inline]
    fn clear(&mut self, idx: usize) {
        self.words[idx / 64] &= !(1u64 << (idx % 64));
    }
}

/// Porcupine-style Wing & Gong / Lowe linearizability checker for key-value histories.
/// Partitions operations by key (since single-key Put/Get/Delete commute across keys)
/// and runs bounded DFS with `(linearized_bitmask, state)` memoization.
pub fn check_linearizability(history: &[HistoryEntry]) -> LinearizabilityResult {
    let mut by_key: BTreeMap<&str, Vec<&HistoryEntry>> = BTreeMap::new();
    for entry in history {
        by_key.entry(entry.key.as_str()).or_default().push(entry);
    }

    for (key, ops) in by_key {
        if !check_single_key(&ops) {
            return LinearizabilityResult::NonLinearizable {
                key: key.to_string(),
                detail: format!(
                    "no valid sequential interleaving for {} operations on key '{}'",
                    ops.len(),
                    key
                ),
            };
        }
    }

    LinearizabilityResult::Linearizable
}

fn step_model(state: &Option<String>, kind: &OpKind, output: &OpOutput) -> Option<Option<String>> {
    match (kind, output) {
        (OpKind::Put(v), OpOutput::Ok) | (OpKind::Put(v), OpOutput::Unknown) => {
            Some(Some(v.clone()))
        }
        (OpKind::Get, OpOutput::Value(observed)) => {
            if state == observed {
                Some(state.clone())
            } else {
                None
            }
        }
        (OpKind::Get, OpOutput::Unknown) => Some(state.clone()),
        (OpKind::Delete, OpOutput::Value(observed)) => {
            if state == observed {
                Some(None)
            } else {
                None
            }
        }
        (OpKind::Delete, OpOutput::Unknown) => Some(None),
        _ => None,
    }
}

fn check_single_key(ops: &[&HistoryEntry]) -> bool {
    if ops.is_empty() {
        return true;
    }

    let n = ops.len();
    let mut endpoints = Vec::with_capacity(n * 2);
    for (idx, op) in ops.iter().enumerate() {
        endpoints.push(Endpoint {
            time: op.invoke_ns,
            is_return: false,
            op_idx: idx,
        });
        if let Some(ret) = op.return_ns {
            endpoints.push(Endpoint {
                time: ret.max(op.invoke_ns),
                is_return: true,
                op_idx: idx,
            });
        }
    }

    // Sort by (time, is_call_before_return, op_idx) so concurrent ops overlap properly.
    endpoints.sort_by(|a, b| {
        a.time
            .cmp(&b.time)
            .then_with(|| a.is_return.cmp(&b.is_return))
            .then_with(|| a.op_idx.cmp(&b.op_idx))
    });

    let mut linearized = BitMask::new(n);
    let mut active = vec![false; n];
    let mut cache: BTreeSet<(BitMask, Option<String>)> = BTreeSet::new();
    let mut steps = 0usize;
    const MAX_DFS_STEPS: usize = 500_000;

    dfs(
        0,
        &endpoints,
        ops,
        &mut active,
        &mut linearized,
        None,
        &mut cache,
        &mut steps,
        MAX_DFS_STEPS,
    )
}

#[allow(clippy::too_many_arguments)]
fn dfs(
    ep_pos: usize,
    endpoints: &[Endpoint],
    ops: &[&HistoryEntry],
    active: &mut [bool],
    linearized: &mut BitMask,
    state: Option<String>,
    cache: &mut BTreeSet<(BitMask, Option<String>)>,
    steps: &mut usize,
    max_steps: usize,
) -> bool {
    *steps += 1;
    if *steps > max_steps {
        return false;
    }

    // Advance past any Call endpoints at the current frontier? No, we process endpoint by endpoint.
    if ep_pos == endpoints.len() {
        // Every operation with a definitive return must have been linearized already
        // (enforced when passing Return endpoints). Remaining active ops are Unknown-output.
        return true;
    }

    let ep = &endpoints[ep_pos];
    if !ep.is_return {
        // Call endpoint: activate operation and continue.
        active[ep.op_idx] = true;
        let ok = dfs(
            ep_pos + 1,
            endpoints,
            ops,
            active,
            linearized,
            state,
            cache,
            steps,
            max_steps,
        );
        active[ep.op_idx] = false;
        return ok;
    }

    // Return endpoint: if this op is already linearized, just advance.
    if linearized.get(ep.op_idx) {
        return dfs(
            ep_pos + 1,
            endpoints,
            ops,
            active,
            linearized,
            state,
            cache,
            steps,
            max_steps,
        );
    }

    // Otherwise, we MUST linearize some subset of currently-active unlinearized operations
    // that includes `ep.op_idx` (or at least linearize `ep.op_idx` before passing its Return).
    let cache_key = (linearized.clone(), state.clone());
    if cache.contains(&cache_key) {
        return false;
    }

    // Try linearizing any active, unlinearized operation right now.
    for i in 0..ops.len() {
        if active[i] && !linearized.get(i) {
            if let Some(next_state) = step_model(&state, &ops[i].kind, &ops[i].output) {
                linearized.set(i);
                if dfs(
                    ep_pos,
                    endpoints,
                    ops,
                    active,
                    linearized,
                    next_state,
                    cache,
                    steps,
                    max_steps,
                ) {
                    return true;
                }
                linearized.clear(i);
            }
        }
    }

    cache.insert(cache_key);
    false
}
