use std::collections::{BTreeMap, BTreeSet};

use crate::env::sim::SimRng;
use crate::env::{NodeId, Rng, SimTime};

/// Configuration for simulated network and node faults.
#[derive(Debug, Clone)]
pub struct FaultConfig {
    pub base_latency_ns: u64,
    pub jitter_ns: u64,
    pub drop_prob: f64,
    pub dup_prob: f64,
    pub reorder_prob: f64,
    pub reorder_extra_ns: u64,
    pub torn_write_prob: f64,
    pub bit_flip_prob: f64,
    pub max_clock_skew_ns: i64,
}

impl Default for FaultConfig {
    fn default() -> Self {
        Self {
            base_latency_ns: 2_000_000,   // 2 ms
            jitter_ns: 5_000_000,         // +0..5 ms
            drop_prob: 0.02,
            dup_prob: 0.01,
            reorder_prob: 0.05,
            reorder_extra_ns: 15_000_000, // +15 ms
            torn_write_prob: 0.15,
            bit_flip_prob: 0.0,
            max_clock_skew_ns: 25_000_000, // +/- 25 ms
        }
    }
}

impl FaultConfig {
    pub fn none() -> Self {
        Self {
            base_latency_ns: 1_000_000,
            jitter_ns: 0,
            drop_prob: 0.0,
            dup_prob: 0.0,
            reorder_prob: 0.0,
            reorder_extra_ns: 0,
            torn_write_prob: 0.0,
            bit_flip_prob: 0.0,
            max_clock_skew_ns: 0,
        }
    }
}

/// A deterministic fault action that can be scheduled, mutated, or minimized by delta debugging.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FaultAction {
    /// Block packets from `from` -> `to` (asymmetric if only one direction is added).
    PartitionLink { from: NodeId, to: NodeId },
    /// Heal packets from `from` -> `to`.
    HealLink { from: NodeId, to: NodeId },
    /// Isolate `node` symmetrically from all `peers`.
    IsolateNode { node: NodeId, peers: Vec<NodeId> },
    /// Heal `node` symmetrically with all `peers`.
    HealNode { node: NodeId, peers: Vec<NodeId> },
    /// Crash `node` (drops volatile state & un-fsynced disk writes).
    CrashNode { node: NodeId },
    /// Restart `node` from its persisted disk state.
    RestartNode { node: NodeId },
    /// Set clock skew on `node` in nanoseconds.
    SetClockSkew { node: NodeId, skew_ns: i64 },
    /// Inject a single-bit corruption on a durable file of `node`.
    CorruptDisk { node: NodeId, file: String },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledFault {
    pub at_ns: SimTime,
    pub action: FaultAction,
}

/// Tracks active network partitions and per-link latencies.
#[derive(Debug, Clone, Default)]
pub struct NetworkTopology {
    /// Set of blocked directed links `(from, to)`.
    pub blocked_links: BTreeSet<(NodeId, NodeId)>,
    /// Optional per-link base latency override.
    pub link_latency_ns: BTreeMap<(NodeId, NodeId), u64>,
}

impl NetworkTopology {
    pub fn is_blocked(&self, from: NodeId, to: NodeId) -> bool {
        self.blocked_links.contains(&(from, to))
    }

    pub fn block_link(&mut self, from: NodeId, to: NodeId) {
        self.blocked_links.insert((from, to));
    }

    pub fn heal_link(&mut self, from: NodeId, to: NodeId) {
        self.blocked_links.remove(&(from, to));
    }

    pub fn isolate_node(&mut self, node: NodeId, peers: &[NodeId]) {
        for &p in peers {
            if p != node {
                self.block_link(node, p);
                self.block_link(p, node);
            }
        }
    }

    pub fn heal_node(&mut self, node: NodeId, peers: &[NodeId]) {
        for &p in peers {
            if p != node {
                self.heal_link(node, p);
                self.heal_link(p, node);
            }
        }
    }

    /// Compute deterministic delivery delay(s) for a packet, or empty if dropped.
    pub fn route_packet(
        &self,
        from: NodeId,
        to: NodeId,
        cfg: &FaultConfig,
        rng: &mut SimRng,
    ) -> Vec<u64> {
        if self.is_blocked(from, to) {
            return Vec::new();
        }
        if rng.gen_bool(cfg.drop_prob) {
            return Vec::new();
        }

        let base = self
            .link_latency_ns
            .get(&(from, to))
            .copied()
            .unwrap_or(cfg.base_latency_ns);
        let jitter = if cfg.jitter_ns > 0 {
            rng.gen_range(0, cfg.jitter_ns + 1)
        } else {
            0
        };
        let reorder = if cfg.reorder_extra_ns > 0 && rng.gen_bool(cfg.reorder_prob) {
            rng.gen_range(1, cfg.reorder_extra_ns + 1)
        } else {
            0
        };

        let mut delays = vec![base + jitter + reorder];
        if rng.gen_bool(cfg.dup_prob) {
            let dup_extra = rng.gen_range(1, (cfg.jitter_ns.max(1_000_000)) + 1);
            delays.push(base + jitter + dup_extra);
        }
        delays
    }
}
