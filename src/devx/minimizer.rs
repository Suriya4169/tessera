use crate::sim::faults::ScheduledFault;
use crate::sim::runner::{run_schedule, run_seed, ScheduledClientOp, SimOutcome, SimScenarioConfig};

#[derive(Debug, Clone)]
pub struct MinimizedResult {
    pub seed: u64,
    pub original_faults: usize,
    pub original_ops: usize,
    pub minimal_faults: Vec<ScheduledFault>,
    pub minimal_ops: Vec<ScheduledClientOp>,
    pub outcome: SimOutcome,
    pub evaluations: usize,
}

/// Delta-debugging (`ddmin`) trace minimizer.
/// Given a failing seed, shrinks both the fault schedule and client operation schedule
/// to a minimal reproducing schedule.
pub fn minimize_seed(seed: u64, cfg: &SimScenarioConfig) -> Option<MinimizedResult> {
    let initial = run_seed(seed, cfg);
    if initial.passed {
        return None;
    }

    let original_faults = initial.faults.len();
    let original_ops = initial.ops.len();
    let mut faults = initial.faults;
    let mut ops = initial.ops;
    let mut evals = 1usize;

    // 1. Shrink faults while keeping ops fixed
    faults = ddmin(&faults, |candidate_faults| {
        evals += 1;
        !run_schedule(seed, cfg, candidate_faults.to_vec(), ops.clone()).passed
    });

    // 2. Shrink ops while keeping minimized faults fixed
    ops = ddmin(&ops, |candidate_ops| {
        evals += 1;
        !run_schedule(seed, cfg, faults.clone(), candidate_ops.to_vec()).passed
    });

    // 3. Second pass on faults now that ops are smaller
    faults = ddmin(&faults, |candidate_faults| {
        evals += 1;
        !run_schedule(seed, cfg, candidate_faults.to_vec(), ops.clone()).passed
    });

    let outcome = run_schedule(seed, cfg, faults.clone(), ops.clone());
    Some(MinimizedResult {
        seed,
        original_faults,
        original_ops,
        minimal_faults: faults,
        minimal_ops: ops,
        outcome,
        evaluations: evals,
    })
}

/// Classic Zeller & Hildebrandt `ddmin` algorithm.
fn ddmin<T: Clone, F: FnMut(&[T]) -> bool>(items: &[T], mut still_fails: F) -> Vec<T> {
    let mut current = items.to_vec();
    if current.is_empty() {
        return current;
    }
    // Check if empty subset already fails
    if still_fails(&[]) {
        return Vec::new();
    }

    let mut n = 2usize;
    while current.len() >= 2 {
        let chunk_size = (current.len() + n - 1) / n;
        let mut reduced = false;

        // Try removing each chunk (complement)
        let mut start = 0usize;
        while start < current.len() {
            let end = (start + chunk_size).min(current.len());
            let mut complement = Vec::with_capacity(current.len() - (end - start));
            complement.extend_from_slice(&current[..start]);
            complement.extend_from_slice(&current[end..]);
            if !complement.is_empty() && still_fails(&complement) {
                current = complement;
                n = (n - 1).max(2);
                reduced = true;
                break;
            }
            start = end;
        }

        if !reduced {
            if n >= current.len() {
                break;
            }
            n = (n * 2).min(current.len());
        }
    }
    current
}
