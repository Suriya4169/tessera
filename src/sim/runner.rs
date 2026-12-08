use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use crate::check::history::{HistoryEntry, OpKind, OpOutput};
use crate::check::invariants::{InvariantMonitor, InvariantViolation};
use crate::check::linearizability::{check_linearizability, LinearizabilityResult};
use crate::env::sim::{DiskFaultConfig, SimClock, SimDisk, SimOutbox, SimRng};
use crate::env::{NodeId, Rng, SimTime};
use crate::raft::bugs::BugFlags;
use crate::raft::net_codec::decode_rpc;
use crate::raft::node::RaftNode;
use crate::raft::types::{ClientOpKind, ClientRequest, KvResponse, Role};

use super::faults::{FaultAction, FaultConfig, NetworkTopology, ScheduledFault};
use super::scheduler::{EventKind, EventScheduler};
use super::trace::{SimTrace, TraceEventKind};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledClientOp {
    pub at_ns: SimTime,
    pub target_node: NodeId,
    pub op_id: u64,
    pub kind: ClientOpKind,
}

#[derive(Debug, Clone)]
pub struct SimScenarioConfig {
    pub num_nodes: u64,
    pub fault_cfg: FaultConfig,
    pub bugs: BugFlags,
    pub num_ops: u64,
    pub num_faults: u64,
    pub record_snapshots: bool,
    pub snapshot_threshold: u64,
}

impl Default for SimScenarioConfig {
    fn default() -> Self {
        Self {
            num_nodes: 3,
            fault_cfg: FaultConfig::default(),
            bugs: BugFlags::default(),
            num_ops: 35,
            num_faults: 8,
            record_snapshots: false,
            snapshot_threshold: 25,
        }
    }
}

#[derive(Debug, Clone)]
pub struct SimOutcome {
    pub seed: u64,
    pub passed: bool,
    pub failure_reason: Option<String>,
    pub invariant_violation: Option<InvariantViolation>,
    pub linearizability: LinearizabilityResult,
    pub trace: SimTrace,
    pub faults: Vec<ScheduledFault>,
    pub ops: Vec<ScheduledClientOp>,
    pub history: Vec<HistoryEntry>,
}

/// Deterministically generates a fault & client-op schedule from `seed`.
pub fn generate_schedule(
    seed: u64,
    cfg: &SimScenarioConfig,
) -> (Vec<ScheduledFault>, Vec<ScheduledClientOp>) {
    let mut rng = SimRng::new(seed ^ 0xa5a5_5a5a_f0f0_0f0f);
    let peers: Vec<NodeId> = (1..=cfg.num_nodes).collect();

    let mut faults = Vec::new();
    let mut next_t = 220_000_000u64; // allow initial election
    for _ in 0..cfg.num_faults {
        next_t += rng.gen_range(40_000_000, 140_000_000);
        let n1 = rng.gen_range(1, cfg.num_nodes + 1);
        let mut n2 = rng.gen_range(1, cfg.num_nodes + 1);
        if n2 == n1 && cfg.num_nodes > 1 {
            n2 = (n1 % cfg.num_nodes) + 1;
        }
        match rng.gen_range(0, 5) {
            0 => {
                // Symmetric node isolation + heal
                faults.push(ScheduledFault {
                    at_ns: next_t,
                    action: FaultAction::IsolateNode {
                        node: n1,
                        peers: peers.clone(),
                    },
                });
                faults.push(ScheduledFault {
                    at_ns: next_t + rng.gen_range(120_000_000, 350_000_000),
                    action: FaultAction::HealNode {
                        node: n1,
                        peers: peers.clone(),
                    },
                });
            }
            1 => {
                // Asymmetric partition + heal
                faults.push(ScheduledFault {
                    at_ns: next_t,
                    action: FaultAction::PartitionLink { from: n1, to: n2 },
                });
                faults.push(ScheduledFault {
                    at_ns: next_t + rng.gen_range(100_000_000, 300_000_000),
                    action: FaultAction::HealLink { from: n1, to: n2 },
                });
            }
            2 => {
                // Crash + restart
                faults.push(ScheduledFault {
                    at_ns: next_t,
                    action: FaultAction::CrashNode { node: n1 },
                });
                faults.push(ScheduledFault {
                    at_ns: next_t + rng.gen_range(80_000_000, 280_000_000),
                    action: FaultAction::RestartNode { node: n1 },
                });
            }
            3 => {
                // Clock skew
                let max_s = cfg.fault_cfg.max_clock_skew_ns.max(1);
                let skew = (rng.gen_range(0, (max_s * 2) as u64) as i64) - max_s;
                faults.push(ScheduledFault {
                    at_ns: next_t,
                    action: FaultAction::SetClockSkew {
                        node: n1,
                        skew_ns: skew,
                    },
                });
            }
            _ => {
                // Crash & immediate restart (tests torn writes / un-fsynced metadata)
                faults.push(ScheduledFault {
                    at_ns: next_t,
                    action: FaultAction::CrashNode { node: n1 },
                });
                faults.push(ScheduledFault {
                    at_ns: next_t + 30_000_000,
                    action: FaultAction::RestartNode { node: n1 },
                });
            }
        }
    }

    let mut ops = Vec::new();
    let mut op_t = 250_000_000u64;
    let keys = ["alpha", "beta", "gamma"];

    for op_id in 1..=cfg.num_ops {
        op_t += rng.gen_range(25_000_000, 85_000_000);
        let target = rng.gen_range(1, cfg.num_nodes + 1);
        let key = keys[(rng.gen_range(0, keys.len() as u64)) as usize].to_string();
        let kind = match rng.gen_range(0, 10) {
            0..=4 => ClientOpKind::Put {
                key,
                value: format!("v{op_id}"),
                session_id: op_id,
                seq_num: 1,
            },
            5..=8 => ClientOpKind::Get { key },
            _ => ClientOpKind::Delete {
                key,
                session_id: op_id,
                seq_num: 1,
            },
        };
        ops.push(ScheduledClientOp {
            at_ns: op_t,
            target_node: target,
            op_id,
            kind,
        });
    }

    (faults, ops)
}

/// Runs a single deterministic simulation for `seed`.
pub fn run_seed(seed: u64, cfg: &SimScenarioConfig) -> SimOutcome {
    let (faults, ops) = generate_schedule(seed, cfg);
    run_schedule(seed, cfg, faults, ops)
}

/// Runs a deterministic simulation with an explicit fault and operation schedule.
/// Used by both `run_seed` and the delta-debugging trace minimizer.
pub fn run_schedule(
    seed: u64,
    cfg: &SimScenarioConfig,
    faults: Vec<ScheduledFault>,
    ops: Vec<ScheduledClientOp>,
) -> SimOutcome {
    let mut root_rng = SimRng::new(seed);
    let global_ns = Arc::new(AtomicU64::new(0));
    let mut scheduler = EventScheduler::new();
    let mut topology = NetworkTopology::default();
    let mut trace = SimTrace::new(seed);
    let outbox = SimOutbox::new();
    let mut invariants = InvariantMonitor::new();

    let peers: Vec<NodeId> = (1..=cfg.num_nodes).collect();
    let mut nodes: BTreeMap<NodeId, RaftNode<SimDisk, SimClock, SimRng>> = BTreeMap::new();
    for &id in &peers {
        let disk = SimDisk::new(DiskFaultConfig {
            torn_write_on_crash_prob: cfg.fault_cfg.torn_write_prob,
            bit_flip_prob: cfg.fault_cfg.bit_flip_prob,
        });
        let clock = SimClock::new(Arc::clone(&global_ns));
        let rng = root_rng.derive(id);
        let mut node = RaftNode::new(id, peers.clone(), disk, clock, rng, cfg.bugs);
        node.snapshot_threshold = cfg.snapshot_threshold;
        nodes.insert(id, node);
    }

    let mut max_time = 1_500_000_000u64;
    for sf in &faults {
        max_time = max_time.max(sf.at_ns + 500_000_000);
        scheduler.schedule(
            sf.at_ns,
            EventKind::Fault {
                action: sf.action.clone(),
            },
        );
    }
    let mut op_map: BTreeMap<u64, ScheduledClientOp> = BTreeMap::new();
    for op in &ops {
        max_time = max_time.max(op.at_ns + 600_000_000);
        op_map.insert(op.op_id, op.clone());
        scheduler.schedule(op.at_ns, EventKind::ClientRequest { request_id: op.op_id });
    }

    // Periodic 10ms tick for all nodes
    let tick_step = 10_000_000u64;
    let mut t = tick_step;
    while t <= max_time {
        scheduler.schedule(t, EventKind::Custom { tag: 0 });
        t += tick_step;
    }

    let mut history_map: BTreeMap<u64, HistoryEntry> = BTreeMap::new();
    let mut retries_left: BTreeMap<u64, u8> = BTreeMap::new();
    let mut last_roles: BTreeMap<NodeId, (u64, Role)> = BTreeMap::new();
    let mut violation: Option<InvariantViolation> = None;
    let mut step = 0u64;

    while let Some(ev) = scheduler.pop_next() {
        step += 1;
        global_ns.store(ev.at_ns, Ordering::Relaxed);

        match ev.kind {
            EventKind::Custom { .. } => {
                for node in nodes.values_mut() {
                    node.tick(&outbox);
                }
            }
            EventKind::PacketDelivery { from, to, payload } => {
                if let Some(node) = nodes.get_mut(&to) {
                    if !node.crashed {
                        let summary = decode_rpc(&payload)
                            .map(|r| r.summary())
                            .unwrap_or_else(|_| format!("{}B", payload.len()));
                        trace.record(
                            step,
                            ev.at_ns,
                            TraceEventKind::MessageDelivered { from, to, summary },
                        );
                        node.on_message(from, &payload, &outbox);
                    }
                }
            }
            EventKind::ClientRequest { request_id } => {
                if let Some(op) = op_map.get(&request_id).cloned() {
                    retries_left.entry(request_id).or_insert(4);
                    history_map.entry(request_id).or_insert_with(|| {
                        let (key, kind) = match &op.kind {
                            ClientOpKind::Put { key, value, .. } => {
                                (key.clone(), OpKind::Put(value.clone()))
                            }
                            ClientOpKind::Get { key } => (key.clone(), OpKind::Get),
                            ClientOpKind::Delete { key, .. } => (key.clone(), OpKind::Delete),
                            ClientOpKind::AddNode { node_id } => {
                                (format!("__cfg_{node_id}"), OpKind::Get)
                            }
                            ClientOpKind::RemoveNode { node_id } => {
                                (format!("__cfg_{node_id}"), OpKind::Get)
                            }
                        };
                        trace.record(
                            step,
                            ev.at_ns,
                            TraceEventKind::ClientInvoked {
                                op_id: request_id,
                                op_desc: format!("{:?} on n{}", op.kind, op.target_node),
                            },
                        );
                        HistoryEntry {
                            op_id: request_id,
                            key,
                            kind,
                            output: OpOutput::Unknown,
                            invoke_ns: ev.at_ns,
                            return_ns: None,
                        }
                    });

                    // Route to known leader if target is crashed or user prefers
                    let target = if nodes
                        .get(&op.target_node)
                        .map(|n| n.crashed)
                        .unwrap_or(true)
                    {
                        nodes
                            .iter()
                            .find(|(_, n)| !n.crashed && n.role == Role::Leader)
                            .map(|(&id, _)| id)
                            .unwrap_or(op.target_node)
                    } else {
                        op.target_node
                    };

                    if let Some(node) = nodes.get_mut(&target) {
                        node.on_client_request(
                            ClientRequest {
                                op_id: op.op_id,
                                kind: op.kind,
                            },
                            &outbox,
                        );
                    }
                }
            }
            EventKind::Fault { action } => match action {
                FaultAction::PartitionLink { from, to } => {
                    topology.block_link(from, to);
                    trace.record(
                        step,
                        ev.at_ns,
                        TraceEventKind::PartitionChanged {
                            detail: format!("block n{from}->n{to}"),
                        },
                    );
                }
                FaultAction::HealLink { from, to } => {
                    topology.heal_link(from, to);
                    trace.record(
                        step,
                        ev.at_ns,
                        TraceEventKind::PartitionChanged {
                            detail: format!("heal n{from}->n{to}"),
                        },
                    );
                }
                FaultAction::IsolateNode { node, peers } => {
                    topology.isolate_node(node, &peers);
                    trace.record(
                        step,
                        ev.at_ns,
                        TraceEventKind::PartitionChanged {
                            detail: format!("isolate n{node}"),
                        },
                    );
                }
                FaultAction::HealNode { node, peers } => {
                    topology.heal_node(node, &peers);
                    trace.record(
                        step,
                        ev.at_ns,
                        TraceEventKind::PartitionChanged {
                            detail: format!("heal n{node}"),
                        },
                    );
                }
                FaultAction::CrashNode { node: nid } => {
                    if let Some(node) = nodes.get_mut(&nid) {
                        node.crashed = true;
                        node.storage.disk.crash(&mut root_rng);
                        trace.record(step, ev.at_ns, TraceEventKind::NodeCrashed { node: nid });
                    }
                }
                FaultAction::RestartNode { node: nid } => {
                    if let Some(node) = nodes.get_mut(&nid) {
                        node.recover();
                        trace.record(step, ev.at_ns, TraceEventKind::NodeRestarted { node: nid });
                    }
                }
                FaultAction::SetClockSkew { node: nid, skew_ns } => {
                    if let Some(node) = nodes.get_mut(&nid) {
                        node.clock.set_skew_ns(skew_ns);
                        trace.record(
                            step,
                            ev.at_ns,
                            TraceEventKind::ClockSkewChanged { node: nid, skew_ns },
                        );
                    }
                }
                FaultAction::CorruptDisk { node: nid, file } => {
                    if let Some(node) = nodes.get_mut(&nid) {
                        node.storage.disk.corrupt_file(&file, &mut root_rng);
                    }
                }
            },
            EventKind::TimerFired { .. } => {}
        }

        // Drain client completions and schedule retries on NotLeader
        for node in nodes.values_mut() {
            for comp in node.drain_completions() {
                match comp.response {
                    KvResponse::Ok => {
                        if let Some(he) = history_map.get_mut(&comp.op_id) {
                            he.output = OpOutput::Ok;
                            he.return_ns = Some(ev.at_ns);
                        }
                        trace.record(
                            step,
                            ev.at_ns,
                            TraceEventKind::ClientCompleted {
                                op_id: comp.op_id,
                                result_desc: "Ok".into(),
                            },
                        );
                    }
                    KvResponse::Value(v) => {
                        if let Some(he) = history_map.get_mut(&comp.op_id) {
                            he.output = OpOutput::Value(v.clone());
                            he.return_ns = Some(ev.at_ns);
                        }
                        trace.record(
                            step,
                            ev.at_ns,
                            TraceEventKind::ClientCompleted {
                                op_id: comp.op_id,
                                result_desc: format!("Value({v:?})"),
                            },
                        );
                    }
                    KvResponse::NotLeader { leader_hint } => {
                        let left = retries_left.get_mut(&comp.op_id).copied().unwrap_or(0);
                        if left > 0 {
                            retries_left.insert(comp.op_id, left - 1);
                            if let Some(op) = op_map.get_mut(&comp.op_id) {
                                op.target_node = leader_hint.unwrap_or_else(|| {
                                    (op.target_node % cfg.num_nodes) + 1
                                });
                            }
                            scheduler.schedule_after(
                                35_000_000,
                                EventKind::ClientRequest {
                                    request_id: comp.op_id,
                                },
                            );
                        }
                    }
                    KvResponse::ConfigChangeInProgress | KvResponse::Error(_) => {}
                }
            }
        }

        // Drain network outbox
        for (from, to, payload) in outbox.drain() {
            let summary = decode_rpc(&payload)
                .map(|r| r.summary())
                .unwrap_or_else(|_| format!("{}B", payload.len()));
            let delays = topology.route_packet(from, to, &cfg.fault_cfg, &mut root_rng);
            if delays.is_empty() {
                trace.record(
                    step,
                    ev.at_ns,
                    TraceEventKind::MessageDropped {
                        from,
                        to,
                        reason: summary,
                    },
                );
            } else {
                for d in delays {
                    trace.record(
                        step,
                        ev.at_ns,
                        TraceEventKind::MessageSent {
                            from,
                            to,
                            summary: summary.clone(),
                        },
                    );
                    scheduler.schedule_after(
                        d,
                        EventKind::PacketDelivery {
                            from,
                            to,
                            payload: payload.clone(),
                        },
                    );
                }
            }
        }

        // Record role/leader changes
        for (&id, node) in &nodes {
            let changed = last_roles
                .get(&id)
                .map(|&(t, r)| t != node.current_term || r != node.role)
                .unwrap_or(true);
            if changed {
                last_roles.insert(id, (node.current_term, node.role));
                trace.record(
                    step,
                    ev.at_ns,
                    TraceEventKind::LeaderChanged {
                        node: id,
                        term: node.current_term,
                        role: format!("{:?}", node.role),
                    },
                );
            }
        }

        if cfg.record_snapshots && step % 5 == 0 {
            let snap_map = nodes
                .iter()
                .map(|(&id, n)| (id, n.state_summary()))
                .collect();
            trace.record_snapshot(step, ev.at_ns, snap_map);
        }

        // Continuous invariant check
        if let Some(v) = invariants.check(&nodes) {
            trace.record(
                step,
                ev.at_ns,
                TraceEventKind::InvariantViolation {
                    invariant: v.invariant.clone(),
                    detail: v.detail.clone(),
                },
            );
            violation = Some(v);
            break;
        }
    }

    let history: Vec<HistoryEntry> = history_map.into_values().collect();
    let linearizability = if violation.is_none() {
        check_linearizability(&history)
    } else {
        LinearizabilityResult::Linearizable
    };

    let mut passed = true;
    let mut failure_reason = None;

    if let Some(ref v) = violation {
        passed = false;
        failure_reason = Some(format!("Invariant [{}]: {}", v.invariant, v.detail));
    } else if let LinearizabilityResult::NonLinearizable { ref key, ref detail } = linearizability
    {
        passed = false;
        failure_reason = Some(format!("Linearizability violation on '{key}': {detail}"));
        trace.record(
            step + 1,
            global_ns.load(Ordering::Relaxed),
            TraceEventKind::InvariantViolation {
                invariant: "Linearizability".into(),
                detail: detail.clone(),
            },
        );
    }

    SimOutcome {
        seed,
        passed,
        failure_reason,
        invariant_violation: violation,
        linearizability,
        trace,
        faults,
        ops,
        history,
    }
}

#[derive(Debug, Clone)]
pub struct FuzzReport {
    pub total_run: u64,
    pub passed: u64,
    pub failed: u64,
    pub first_failure_seed: Option<u64>,
    pub first_failure_reason: Option<String>,
    pub seeds_to_first_failure: Option<u64>,
    pub elapsed_secs: f64,
}

/// Fuzz `count` seeds starting at `start_seed` across `threads` worker threads.
/// If `stop_on_first` is true, stops as soon as any seed fails.
pub fn fuzz_seeds(
    start_seed: u64,
    count: u64,
    threads: usize,
    cfg: &SimScenarioConfig,
    stop_on_first: bool,
) -> FuzzReport {
    let start = Instant::now();
    let next_offset = AtomicU64::new(0);
    let passed_cnt = AtomicU64::new(0);
    let failed_cnt = AtomicU64::new(0);
    let found_flag = AtomicBool::new(false);
    let first_failure: Mutex<Option<(u64, String, u64)>> = Mutex::new(None);
    let num_threads = threads.max(1);

    std::thread::scope(|s| {
        for _ in 0..num_threads {
            s.spawn(|| loop {
                if stop_on_first && found_flag.load(Ordering::Relaxed) {
                    break;
                }
                let offset = next_offset.fetch_add(1, Ordering::Relaxed);
                if offset >= count {
                    break;
                }
                let seed = start_seed + offset;
                let outcome = run_seed(seed, cfg);
                if outcome.passed {
                    passed_cnt.fetch_add(1, Ordering::Relaxed);
                } else {
                    failed_cnt.fetch_add(1, Ordering::Relaxed);
                    let reason = outcome
                        .failure_reason
                        .unwrap_or_else(|| "unknown failure".into());
                    let mut guard = first_failure.lock().unwrap();
                    if guard.is_none() || guard.as_ref().unwrap().0 > seed {
                        *guard = Some((seed, reason, offset + 1));
                    }
                    if stop_on_first {
                        found_flag.store(true, Ordering::Relaxed);
                    }
                }
            });
        }
    });

    let elapsed_secs = start.elapsed().as_secs_f64();
    let passed = passed_cnt.load(Ordering::Relaxed);
    let failed = failed_cnt.load(Ordering::Relaxed);
    let first = first_failure.into_inner().unwrap();

    FuzzReport {
        total_run: passed + failed,
        passed,
        failed,
        first_failure_seed: first.as_ref().map(|x| x.0),
        first_failure_reason: first.as_ref().map(|x| x.1.clone()),
        seeds_to_first_failure: first.as_ref().map(|x| x.2),
        elapsed_secs,
    }
}
