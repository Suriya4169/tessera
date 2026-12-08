use std::collections::BTreeMap;
use std::sync::atomic::AtomicU64;
use std::sync::Arc;

use crate::env::sim::{DiskFaultConfig, SimClock, SimDisk, SimOutbox, SimRng};
use crate::env::{Clock, Disk, Network, NodeId, Rng, SimTime};
use crate::sim::faults::{FaultAction, FaultConfig, NetworkTopology, ScheduledFault};
use crate::sim::scheduler::{EventKind, EventScheduler};
use crate::sim::trace::{SimTrace, TraceEventKind};

/// A simple replicated counter node used to validate the deterministic simulator.
/// Each node maintains a persisted counter on `SimDisk`, broadcasts increments to peers,
/// and applies a simple G-Counter merge (per-node max vector) to converge after faults heal.
pub struct ToyCounterNode {
    pub id: NodeId,
    pub peers: Vec<NodeId>,
    pub counts: BTreeMap<NodeId, u64>,
    pub disk: SimDisk,
    pub clock: SimClock,
    pub rng: SimRng,
    pub crashed: bool,
    pub last_tick_ns: SimTime,
}

impl ToyCounterNode {
    pub fn new(
        id: NodeId,
        peers: Vec<NodeId>,
        disk: SimDisk,
        clock: SimClock,
        rng: SimRng,
    ) -> Self {
        let mut node = Self {
            id,
            peers,
            counts: BTreeMap::new(),
            disk,
            clock,
            rng,
            crashed: false,
            last_tick_ns: 0,
        };
        node.recover();
        node
    }

    pub fn recover(&mut self) {
        self.counts.clear();
        if let Ok(bytes) = self.disk.read_all("counter.dat") {
            if bytes.len() >= 8 && bytes.len() % 16 == 0 {
                for chunk in bytes.chunks_exact(16) {
                    let nid = u64::from_le_bytes(chunk[0..8].try_into().unwrap());
                    let val = u64::from_le_bytes(chunk[8..16].try_into().unwrap());
                    self.counts.insert(nid, val);
                }
            }
        }
        self.crashed = false;
    }

    pub fn total(&self) -> u64 {
        self.counts.values().sum()
    }

    fn persist(&mut self, do_fsync: bool) {
        let mut buf = Vec::with_capacity(self.counts.len() * 16);
        for (&nid, &val) in &self.counts {
            buf.extend_from_slice(&nid.to_le_bytes());
            buf.extend_from_slice(&val.to_le_bytes());
        }
        let _ = self.disk.write_at("counter.dat", 0, &buf);
        let _ = self.disk.truncate("counter.dat", buf.len() as u64);
        if do_fsync {
            let _ = self.disk.fsync("counter.dat");
        }
    }

    pub fn increment(&mut self, outbox: &SimOutbox, do_fsync: bool) {
        if self.crashed {
            return;
        }
        *self.counts.entry(self.id).or_insert(0) += 1;
        self.last_tick_ns = self.clock.now_ns();
        self.persist(do_fsync);
        self.gossip(outbox);
    }

    pub fn gossip(&mut self, outbox: &SimOutbox) {
        if self.crashed {
            return;
        }
        let mut payload = Vec::with_capacity(self.counts.len() * 16);
        for (&nid, &val) in &self.counts {
            payload.extend_from_slice(&nid.to_le_bytes());
            payload.extend_from_slice(&val.to_le_bytes());
        }
        outbox.broadcast(self.id, &self.peers, payload);
    }

    pub fn on_message(&mut self, payload: &[u8], outbox: &SimOutbox) {
        if self.crashed {
            return;
        }
        if payload.len() % 16 != 0 {
            return;
        }
        let mut changed = false;
        for chunk in payload.chunks_exact(16) {
            let nid = u64::from_le_bytes(chunk[0..8].try_into().unwrap());
            let val = u64::from_le_bytes(chunk[8..16].try_into().unwrap());
            let entry = self.counts.entry(nid).or_insert(0);
            if val > *entry {
                *entry = val;
                changed = true;
            }
        }
        if changed {
            self.persist(true);
            // Random jittered gossip reply check using node RNG
            if self.rng.gen_bool(0.25) {
                self.gossip(outbox);
            }
        }
    }
}

/// Runs a deterministic simulation of `ToyCounterNode`s and returns the full trace and final totals.
pub fn run_toy_sim(
    seed: u64,
    num_nodes: u64,
    fault_cfg: FaultConfig,
    scheduled_faults: Vec<ScheduledFault>,
    increments: u64,
) -> (SimTrace, BTreeMap<NodeId, u64>) {
    let mut root_rng = SimRng::new(seed);
    let global_ns = Arc::new(AtomicU64::new(0));
    let mut scheduler = EventScheduler::new();
    let mut topology = NetworkTopology::default();
    let mut trace = SimTrace::new(seed);
    let outbox = SimOutbox::new();

    let peers: Vec<NodeId> = (1..=num_nodes).collect();
    let mut nodes: BTreeMap<NodeId, ToyCounterNode> = BTreeMap::new();
    for &id in &peers {
        let disk = SimDisk::new(DiskFaultConfig {
            torn_write_on_crash_prob: fault_cfg.torn_write_prob,
            bit_flip_prob: fault_cfg.bit_flip_prob,
        });
        let clock = SimClock::new(Arc::clone(&global_ns));
        let rng = root_rng.derive(id);
        nodes.insert(id, ToyCounterNode::new(id, peers.clone(), disk, clock, rng));
    }

    for sf in scheduled_faults {
        scheduler.schedule(sf.at_ns, EventKind::Fault { action: sf.action });
    }

    // Schedule periodic increments + gossip ticks.
    for i in 0..increments {
        let at_ns = (i + 1) * 10_000_000;
        let target = root_rng.gen_range(1, num_nodes + 1);
        scheduler.schedule(at_ns, EventKind::Custom { tag: target });
    }
    // Schedule final gossip rounds after faults heal so all live nodes converge.
    let settle_start = (increments + 2) * 10_000_000;
    for r in 0..5 {
        for &id in &peers {
            scheduler.schedule(
                settle_start + r * 20_000_000,
                EventKind::TimerFired {
                    node: id,
                    timer_id: 1,
                },
            );
        }
    }

    let mut step = 0u64;
    while let Some(ev) = scheduler.pop_next() {
        step += 1;
        global_ns.store(ev.at_ns, std::sync::atomic::Ordering::Relaxed);

        match ev.kind {
            EventKind::Custom { tag: node_id } => {
                if let Some(node) = nodes.get_mut(&node_id) {
                    node.increment(&outbox, true);
                }
            }
            EventKind::TimerFired { node: node_id, .. } => {
                if let Some(node) = nodes.get_mut(&node_id) {
                    node.gossip(&outbox);
                }
            }
            EventKind::PacketDelivery { from, to, payload } => {
                if let Some(node) = nodes.get_mut(&to) {
                    if !node.crashed {
                        trace.record(
                            step,
                            ev.at_ns,
                            TraceEventKind::MessageDelivered {
                                from,
                                to,
                                summary: format!("gossip({}B)", payload.len()),
                            },
                        );
                        node.on_message(&payload, &outbox);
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
                            detail: format!("block {from}->{to}"),
                        },
                    );
                }
                FaultAction::HealLink { from, to } => {
                    topology.heal_link(from, to);
                    trace.record(
                        step,
                        ev.at_ns,
                        TraceEventKind::PartitionChanged {
                            detail: format!("heal {from}->{to}"),
                        },
                    );
                }
                FaultAction::IsolateNode { node, peers } => {
                    topology.isolate_node(node, &peers);
                    trace.record(
                        step,
                        ev.at_ns,
                        TraceEventKind::PartitionChanged {
                            detail: format!("isolate {node}"),
                        },
                    );
                }
                FaultAction::HealNode { node, peers } => {
                    topology.heal_node(node, &peers);
                    trace.record(
                        step,
                        ev.at_ns,
                        TraceEventKind::PartitionChanged {
                            detail: format!("heal {node}"),
                        },
                    );
                }
                FaultAction::CrashNode { node: nid } => {
                    if let Some(node) = nodes.get_mut(&nid) {
                        node.crashed = true;
                        node.disk.crash(&mut root_rng);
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
                        node.disk.corrupt_file(&file, &mut root_rng);
                    }
                }
            },
            EventKind::ClientRequest { .. } => {}
        }

        for (from, to, payload) in outbox.drain() {
            let delays = topology.route_packet(from, to, &fault_cfg, &mut root_rng);
            if delays.is_empty() {
                trace.record(
                    step,
                    ev.at_ns,
                    TraceEventKind::MessageDropped {
                        from,
                        to,
                        reason: "network fault".into(),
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
                            summary: format!("gossip({}B)", payload.len()),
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
    }

    let totals = nodes.into_iter().map(|(id, n)| (id, n.total())).collect();
    (trace, totals)
}
