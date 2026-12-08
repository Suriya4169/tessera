use std::collections::BTreeSet;
use std::process::Command;

use crate::sim::faults::FaultAction;
use crate::sim::trace::TraceEventKind;

use super::minimizer::MinimizedResult;

#[derive(Debug, Clone)]
pub struct BugCluster {
    pub cluster_id: usize,
    pub seeds: Vec<u64>,
    pub representative_seed: u64,
    pub signature: BTreeSet<String>,
    pub failure_reason: String,
    pub suggestion: String,
}

/// Extract a deterministic feature set from a minimized failing trace for clustering.
pub fn trace_features(res: &MinimizedResult) -> BTreeSet<String> {
    let mut feats = BTreeSet::new();
    if let Some(ref v) = res.outcome.invariant_violation {
        feats.insert(format!("inv:{}", v.invariant));
    } else if let Some(ref r) = res.outcome.failure_reason {
        if r.contains("Linearizability") {
            feats.insert("inv:Linearizability".to_string());
        }
    }
    for sf in &res.minimal_faults {
        let tag = match &sf.action {
            FaultAction::PartitionLink { .. } | FaultAction::HealLink { .. } => "fault:AsymPartition",
            FaultAction::IsolateNode { .. } | FaultAction::HealNode { .. } => "fault:SymPartition",
            FaultAction::CrashNode { .. } | FaultAction::RestartNode { .. } => "fault:CrashRestart",
            FaultAction::SetClockSkew { .. } => "fault:ClockSkew",
            FaultAction::CorruptDisk { .. } => "fault:DiskCorrupt",
        };
        feats.insert(tag.to_string());
    }
    for ev in &res.outcome.trace.entries {
        match &ev.kind {
            TraceEventKind::NodeCrashed { .. } => {
                feats.insert("ev:Crash".into());
            }
            TraceEventKind::PartitionChanged { .. } => {
                feats.insert("ev:Partition".into());
            }
            TraceEventKind::LeaderChanged { role, .. } if role == "Leader" => {
                feats.insert("ev:LeaderElected".into());
            }
            _ => {}
        }
    }
    feats
}

pub fn jaccard_similarity(a: &BTreeSet<String>, b: &BTreeSet<String>) -> f64 {
    if a.is_empty() && b.is_empty() {
        return 1.0;
    }
    let inter = a.intersection(b).count() as f64;
    let union = a.union(b).count() as f64;
    if union == 0.0 {
        0.0
    } else {
        inter / union
    }
}

/// Group minimized failing seeds into distinct bug clusters by trace similarity (Jaccard >= 0.65),
/// then generate an LLM-assisted (or offline heuristic) root-cause suggestion for each cluster.
pub fn triage_failures(results: &[MinimizedResult]) -> Vec<BugCluster> {
    let mut clusters: Vec<BugCluster> = Vec::new();

    for res in results {
        let feats = trace_features(res);
        let reason = res
            .outcome
            .failure_reason
            .clone()
            .unwrap_or_else(|| "unknown failure".into());

        let mut placed = false;
        for c in &mut clusters {
            if jaccard_similarity(&c.signature, &feats) >= 0.65 {
                c.seeds.push(res.seed);
                placed = true;
                break;
            }
        }
        if !placed {
            let suggestion = summarize_root_cause(res);
            clusters.push(BugCluster {
                cluster_id: clusters.len() + 1,
                seeds: vec![res.seed],
                representative_seed: res.seed,
                signature: feats,
                failure_reason: reason,
                suggestion,
            });
        }
    }

    clusters
}

/// Produces a root-cause hypothesis for a minimized failing trace.
/// Uses an external LLM if `OPENAI_API_KEY` is configured, otherwise a deterministic heuristic.
/// Always labeled as a non-authoritative suggestion.
pub fn summarize_root_cause(res: &MinimizedResult) -> String {
    let prompt = build_triage_prompt(res);
    if let Ok(api_key) = std::env::var("OPENAI_API_KEY") {
        if !api_key.trim().is_empty() {
            if let Some(llm_text) = call_openai_curl(&api_key, &prompt) {
                return format!(
                    "[AI SUGGESTION — Not source of truth; deterministic checks are authoritative]\n{llm_text}"
                );
            }
        }
    }

    let heuristic = offline_heuristic_summary(res);
    format!(
        "[SUGGESTION (Offline Heuristic) — Not source of truth; deterministic checks are authoritative]\n{heuristic}"
    )
}

fn build_triage_prompt(res: &MinimizedResult) -> String {
    let mut s = format!(
        "Seed: {}\nFailure: {}\nMinimal Faults ({}): {:?}\nMinimal Ops ({}): {:?}\nTail Events:\n",
        res.seed,
        res.outcome.failure_reason.as_deref().unwrap_or("unknown"),
        res.minimal_faults.len(),
        res.minimal_faults,
        res.minimal_ops.len(),
        res.minimal_ops
    );
    let tail_start = res.outcome.trace.entries.len().saturating_sub(15);
    for e in &res.outcome.trace.entries[tail_start..] {
        s.push_str(&format!("  step={} t={}ms {:?}\n", e.step, e.time_ns / 1_000_000, e.kind));
    }
    s
}

fn offline_heuristic_summary(res: &MinimizedResult) -> String {
    let reason = res.outcome.failure_reason.as_deref().unwrap_or("");
    let has_crash = res
        .minimal_faults
        .iter()
        .any(|f| matches!(f.action, FaultAction::CrashNode { .. }));
    let has_partition = res.minimal_faults.iter().any(|f| {
        matches!(
            f.action,
            FaultAction::IsolateNode { .. } | FaultAction::PartitionLink { .. }
        )
    });

    if reason.contains("StateMachineSafety") {
        "Likely Raft Figure 8 / previous-term commit or log-matching bug: a leader committed or applied an entry from an older term before establishing commitment in its own term, allowing a subsequent leader to overwrite it.".into()
    } else if reason.contains("LeaderCompleteness") && has_crash {
        "Likely durability / missing fsync bug: a node crashed after acknowledging or voting and lost un-fsynced WAL or term/vote metadata on restart.".into()
    } else if reason.contains("LeaderCompleteness") {
        "Likely term-check or election-up-to-date bug: a stale leader or candidate failed to step down on a higher term or elected a leader without all committed entries.".into()
    } else if reason.contains("Linearizability") && has_partition {
        "Likely stale ReadIndex / split-brain read bug: a partitioned leader served a Get without confirming majority heartbeat quorum.".into()
    } else if reason.contains("Linearizability") {
        "Likely non-idempotent retry or session deduplication bug: a retried Put/Delete was applied multiple times or out of order.".into()
    } else {
        "Inspect the minimized fault schedule and tail trace events around the invariant violation.".into()
    }
}

fn call_openai_curl(api_key: &str, prompt: &str) -> Option<String> {
    let escaped_prompt = prompt
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n");
    let body = format!(
        r#"{{"model":"gpt-4o-mini","messages":[{{"role":"system","content":"You are a distributed systems debugger. Given a minimized Raft simulation trace, concisely hypothesize the root cause in 2-3 sentences."}},{{"role":"user","content":"{escaped_prompt}"}}],"max_tokens":180}}"#
    );
    let output = Command::new("curl")
        .args([
            "-sS",
            "--max-time",
            "8",
            "https://api.openai.com/v1/chat/completions",
            "-H",
            &format!("Authorization: Bearer {api_key}"),
            "-H",
            "Content-Type: application/json",
            "-d",
            &body,
        ])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&output.stdout).to_string();
    // Minimal JSON extraction for "content": "..."
    let marker = "\"content\":";
    let idx = text.find(marker)?;
    let rest = text[idx + marker.len()..].trim_start();
    if let Some(stripped) = rest.strip_prefix('"') {
        let mut out = String::new();
        let mut esc = false;
        for ch in stripped.chars() {
            if esc {
                match ch {
                    'n' => out.push('\n'),
                    '"' => out.push('"'),
                    '\\' => out.push('\\'),
                    _ => out.push(ch),
                }
                esc = false;
            } else if ch == '\\' {
                esc = true;
            } else if ch == '"' {
                return Some(out);
            } else {
                out.push(ch);
            }
        }
    }
    None
}
