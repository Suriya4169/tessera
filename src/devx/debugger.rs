use std::io::{self, BufRead, Write};

use crate::env::NodeId;
use crate::sim::runner::{run_seed, SimScenarioConfig};
use crate::sim::trace::{ClusterSnapshot, SimTrace, TraceEntry};

pub struct TimeTravelDebugger {
    pub trace: SimTrace,
    pub cursor: usize,
}

impl TimeTravelDebugger {
    pub fn from_seed(seed: u64, mut cfg: SimScenarioConfig) -> Self {
        cfg.record_snapshots = true;
        let outcome = run_seed(seed, &cfg);
        Self {
            trace: outcome.trace,
            cursor: 0,
        }
    }

    pub fn step_forward(&mut self, n: usize) {
        if self.trace.entries.is_empty() {
            return;
        }
        self.cursor = (self.cursor + n).min(self.trace.entries.len() - 1);
    }

    pub fn step_backward(&mut self, n: usize) {
        self.cursor = self.cursor.saturating_sub(n);
    }

    pub fn goto_step(&mut self, target_step: u64) {
        if let Some(pos) = self
            .trace
            .entries
            .iter()
            .position(|e| e.step >= target_step)
        {
            self.cursor = pos;
        }
    }

    pub fn goto_time_ms(&mut self, ms: f64) {
        let target_ns = (ms * 1_000_000.0) as u64;
        if let Some(pos) = self
            .trace
            .entries
            .iter()
            .position(|e| e.time_ns >= target_ns)
        {
            self.cursor = pos;
        }
    }

    pub fn current_entry(&self) -> Option<&TraceEntry> {
        self.trace.entries.get(self.cursor)
    }

    pub fn nearest_snapshot(&self) -> Option<&ClusterSnapshot> {
        let cur_step = self.current_entry()?.step;
        self.trace
            .snapshots
            .iter()
            .rev()
            .find(|s| s.step <= cur_step)
            .or_else(|| self.trace.snapshots.first())
    }

    pub fn inspect_node(&self, node_id: Option<NodeId>) -> String {
        match self.nearest_snapshot() {
            Some(snap) => {
                let mut out = format!(
                    "Snapshot @ step={} time={:.3}ms:\n",
                    snap.step,
                    (snap.time_ns as f64) / 1_000_000.0
                );
                for (&id, summary) in &snap.nodes {
                    if node_id.map(|x| x == id).unwrap_or(true) {
                        out.push_str(&format!("  n{id}: {summary}\n"));
                    }
                }
                out
            }
            None => "No snapshots recorded.\n".to_string(),
        }
    }

    pub fn run_repl(&mut self) -> io::Result<()> {
        println!(
            "Tessera Time-Travel Debugger | Seed {} | {} events, {} snapshots",
            self.trace.seed,
            self.trace.entries.len(),
            self.trace.snapshots.len()
        );
        println!("Commands: n [k], p [k], goto <step>, time <ms>, state [node_id], events [k], export <file.html>, q");

        let stdin = io::stdin();
        let mut stdout = io::stdout();
        loop {
            if let Some(ev) = self.current_entry() {
                print!(
                    "[idx={}/{} step={} t={:.3}ms] > ",
                    self.cursor,
                    self.trace.entries.len().saturating_sub(1),
                    ev.step,
                    (ev.time_ns as f64) / 1_000_000.0
                );
            } else {
                print!("[empty] > ");
            }
            stdout.flush()?;

            let mut line = String::new();
            if stdin.lock().read_line(&mut line)? == 0 {
                break;
            }
            let parts: Vec<&str> = line.split_whitespace().collect();
            if parts.is_empty() {
                continue;
            }
            match parts[0] {
                "n" | "next" => {
                    let k = parts.get(1).and_then(|s| s.parse().ok()).unwrap_or(1);
                    self.step_forward(k);
                    if let Some(ev) = self.current_entry() {
                        println!("  {:?}", ev.kind);
                    }
                }
                "p" | "prev" | "back" => {
                    let k = parts.get(1).and_then(|s| s.parse().ok()).unwrap_or(1);
                    self.step_backward(k);
                    if let Some(ev) = self.current_entry() {
                        println!("  {:?}", ev.kind);
                    }
                }
                "goto" => {
                    if let Some(s) = parts.get(1).and_then(|x| x.parse().ok()) {
                        self.goto_step(s);
                        if let Some(ev) = self.current_entry() {
                            println!("  {:?}", ev.kind);
                        }
                    }
                }
                "time" => {
                    if let Some(ms) = parts.get(1).and_then(|x| x.parse().ok()) {
                        self.goto_time_ms(ms);
                        if let Some(ev) = self.current_entry() {
                            println!("  {:?}", ev.kind);
                        }
                    }
                }
                "state" => {
                    let nid = parts.get(1).and_then(|x| x.parse().ok());
                    print!("{}", self.inspect_node(nid));
                }
                "events" => {
                    let k = parts.get(1).and_then(|s| s.parse().ok()).unwrap_or(10);
                    let start = self.cursor.saturating_sub(k / 2);
                    let end = (start + k).min(self.trace.entries.len());
                    for i in start..end {
                        let marker = if i == self.cursor { "=>" } else { "  " };
                        let e = &self.trace.entries[i];
                        println!(
                            "{marker} [{i}] step={} t={:.3}ms {:?}",
                            e.step,
                            (e.time_ns as f64) / 1_000_000.0,
                            e.kind
                        );
                    }
                }
                "export" => {
                    let path = parts.get(1).copied().unwrap_or("timeline.html");
                    std::fs::write(path, self.trace.export_html())?;
                    println!("Exported HTML timeline to {path}");
                }
                "q" | "quit" | "exit" => break,
                _ => println!("Unknown command. Try: n, p, goto, time, state, events, export, q"),
            }
        }
        Ok(())
    }
}
