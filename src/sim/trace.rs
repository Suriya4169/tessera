use std::collections::BTreeMap;

use crate::env::{NodeId, SimTime};

/// Structured trace record emitted during simulation for debugging, minimization, and visualization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TraceEventKind {
    MessageSent {
        from: NodeId,
        to: NodeId,
        summary: String,
    },
    MessageDelivered {
        from: NodeId,
        to: NodeId,
        summary: String,
    },
    MessageDropped {
        from: NodeId,
        to: NodeId,
        reason: String,
    },
    NodeCrashed {
        node: NodeId,
    },
    NodeRestarted {
        node: NodeId,
    },
    PartitionChanged {
        detail: String,
    },
    ClockSkewChanged {
        node: NodeId,
        skew_ns: i64,
    },
    LeaderChanged {
        node: NodeId,
        term: u64,
        role: String,
    },
    ClientInvoked {
        op_id: u64,
        op_desc: String,
    },
    ClientCompleted {
        op_id: u64,
        result_desc: String,
    },
    InvariantViolation {
        invariant: String,
        detail: String,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TraceEntry {
    pub step: u64,
    pub time_ns: SimTime,
    pub kind: TraceEventKind,
}

/// Snapshot of cluster state at a specific simulation step (used by the time-travel debugger).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ClusterSnapshot {
    pub step: u64,
    pub time_ns: SimTime,
    pub nodes: BTreeMap<NodeId, String>,
}

#[derive(Debug, Default, Clone)]
pub struct SimTrace {
    pub seed: u64,
    pub entries: Vec<TraceEntry>,
    pub snapshots: Vec<ClusterSnapshot>,
}

impl SimTrace {
    pub fn new(seed: u64) -> Self {
        Self {
            seed,
            entries: Vec::new(),
            snapshots: Vec::new(),
        }
    }

    pub fn record(&mut self, step: u64, time_ns: SimTime, kind: TraceEventKind) {
        self.entries.push(TraceEntry {
            step,
            time_ns,
            kind,
        });
    }

    pub fn record_snapshot(&mut self, step: u64, time_ns: SimTime, nodes: BTreeMap<NodeId, String>) {
        self.snapshots.push(ClusterSnapshot {
            step,
            time_ns,
            nodes,
        });
    }

    /// Export a self-contained interactive HTML timeline visualization of messages, crashes, and leader changes.
    pub fn export_html(&self) -> String {
        let mut rows = String::new();
        for e in &self.entries {
            let (category, badge_color, desc) = match &e.kind {
                TraceEventKind::MessageSent { from, to, summary } => (
                    "msg-sent",
                    "#64748b",
                    format!("n{from} -&gt; n{to}: {}", escape_html(summary)),
                ),
                TraceEventKind::MessageDelivered { from, to, summary } => (
                    "msg-recv",
                    "#2563eb",
                    format!("n{from} =&gt; n{to}: {}", escape_html(summary)),
                ),
                TraceEventKind::MessageDropped { from, to, reason } => (
                    "msg-drop",
                    "#f59e0b",
                    format!("DROP n{from} -&gt; n{to} ({})", escape_html(reason)),
                ),
                TraceEventKind::NodeCrashed { node } => (
                    "crash",
                    "#dc2626",
                    format!("CRASH node n{node}"),
                ),
                TraceEventKind::NodeRestarted { node } => (
                    "restart",
                    "#16a34a",
                    format!("RESTART node n{node}"),
                ),
                TraceEventKind::PartitionChanged { detail } => (
                    "partition",
                    "#9333ea",
                    format!("PARTITION {}", escape_html(detail)),
                ),
                TraceEventKind::ClockSkewChanged { node, skew_ns } => (
                    "skew",
                    "#0891b2",
                    format!("SKEW n{node} = {skew_ns}ns"),
                ),
                TraceEventKind::LeaderChanged { node, term, role } => (
                    "leader",
                    "#0d9488",
                    format!("STATE n{node} term={term} role={}", escape_html(role)),
                ),
                TraceEventKind::ClientInvoked { op_id, op_desc } => (
                    "client",
                    "#4f46e5",
                    format!("CLIENT_INVOKE #{op_id}: {}", escape_html(op_desc)),
                ),
                TraceEventKind::ClientCompleted { op_id, result_desc } => (
                    "client",
                    "#059669",
                    format!("CLIENT_DONE #{op_id}: {}", escape_html(result_desc)),
                ),
                TraceEventKind::InvariantViolation { invariant, detail } => (
                    "violation",
                    "#b91c1c",
                    format!(
                        "VIOLATION [{}]: {}",
                        escape_html(invariant),
                        escape_html(detail)
                    ),
                ),
            };
            let ms = (e.time_ns as f64) / 1_000_000.0;
            rows.push_str(&format!(
                "<tr class=\"ev {category}\"><td>{}</td><td>{:.3} ms</td><td><span class=\"badge\" style=\"background:{badge_color}\">{category}</span></td><td>{desc}</td></tr>\n",
                e.step, ms
            ));
        }

        format!(
            r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8"/>
<title>Tessera Simulation Timeline (Seed {})</title>
<style>
  body {{ font-family: ui-monospace, SFMono-Regular, Menlo, monospace; margin: 24px; background: #0f172a; color: #e2e8f0; }}
  h1 {{ font-size: 18px; margin-bottom: 8px; }}
  .controls {{ margin: 12px 0; display: flex; gap: 8px; flex-wrap: wrap; }}
  button {{ background: #1e293b; color: #e2e8f0; border: 1px solid #334155; padding: 6px 10px; border-radius: 6px; cursor: pointer; }}
  button.active {{ background: #2563eb; border-color: #3b82f6; }}
  table {{ width: 100%; border-collapse: collapse; font-size: 13px; }}
  th, td {{ text-align: left; padding: 6px 10px; border-bottom: 1px solid #1e293b; }}
  th {{ background: #1e293b; position: sticky; top: 0; }}
  .badge {{ color: #fff; padding: 2px 6px; border-radius: 4px; font-size: 11px; }}
  .violation {{ background: rgba(185, 28, 28, 0.25); }}
</style>
</head>
<body>
<h1>Tessera Deterministic Simulation Timeline &mdash; Seed {} ({} events)</h1>
<div class="controls">
  <button onclick="filterCat('all')" class="active">All</button>
  <button onclick="filterCat('leader')">Leader/Role</button>
  <button onclick="filterCat('crash')">Crashes</button>
  <button onclick="filterCat('partition')">Partitions</button>
  <button onclick="filterCat('client')">Client Ops</button>
  <button onclick="filterCat('violation')">Violations</button>
</div>
<table>
  <thead><tr><th>Step</th><th>Virtual Time</th><th>Type</th><th>Detail</th></tr></thead>
  <tbody>
  {}
  </tbody>
</table>
<script>
function filterCat(cat) {{
  document.querySelectorAll('.controls button').forEach(b => b.classList.remove('active'));
  event.target.classList.add('active');
  document.querySelectorAll('tbody tr.ev').forEach(tr => {{
    if (cat === 'all' || tr.classList.contains(cat)) {{
      tr.style.display = '';
    }} else {{
      tr.style.display = 'none';
    }}
  }});
}}
</script>
</body>
</html>"#,
            self.seed,
            self.seed,
            self.entries.len(),
            rows
        )
    }
}

fn escape_html(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}
