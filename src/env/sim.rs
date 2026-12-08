use std::collections::BTreeMap;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::Arc;

use super::{Clock, Disk, DiskError, NodeId, Rng, SimTime};

/// Deterministic SplitMix64 + Xoshiro256++ PRNG.
/// Every simulation seed produces an identical stream across platforms.
#[derive(Debug, Clone)]
pub struct SimRng {
    s: [u64; 4],
}

impl SimRng {
    pub fn new(seed: u64) -> Self {
        let mut sm = seed;
        let mut next_sm = || {
            sm = sm.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut z = sm;
            z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            z ^ (z >> 31)
        };
        Self {
            s: [next_sm(), next_sm(), next_sm(), next_sm()],
        }
    }

    /// Derive an independent deterministic sub-stream for a specific node or subsystem.
    pub fn derive(&self, tag: u64) -> Self {
        let mixed = self.s[0] ^ tag.wrapping_mul(0x9e37_79b9_7f4a_7c15);
        Self::new(mixed)
    }

    #[inline]
    fn rotl(x: u64, k: u32) -> u64 {
        (x << k) | (x >> (64 - k))
    }
}

impl Rng for SimRng {
    fn next_u64(&mut self) -> u64 {
        let result = Self::rotl(self.s[0].wrapping_add(self.s[3]), 23).wrapping_add(self.s[0]);
        let t = self.s[1] << 17;

        self.s[2] ^= self.s[0];
        self.s[3] ^= self.s[1];
        self.s[1] ^= self.s[2];
        self.s[0] ^= self.s[3];

        self.s[2] ^= t;
        self.s[3] = Self::rotl(self.s[3], 45);
        result
    }
}

/// Shared virtual clock with per-node clock skew support.
#[derive(Debug, Clone)]
pub struct SimClock {
    global_ns: Arc<AtomicU64>,
    skew_ns: Arc<AtomicI64>,
}

impl SimClock {
    pub fn new(global_ns: Arc<AtomicU64>) -> Self {
        Self {
            global_ns,
            skew_ns: Arc::new(AtomicI64::new(0)),
        }
    }

    pub fn set_skew_ns(&self, skew: i64) {
        self.skew_ns.store(skew, Ordering::Relaxed);
    }

    pub fn skew_ns(&self) -> i64 {
        self.skew_ns.load(Ordering::Relaxed)
    }
}

impl Clock for SimClock {
    fn now_ns(&self) -> SimTime {
        let base = self.global_ns.load(Ordering::Relaxed) as i128;
        let skew = self.skew_ns.load(Ordering::Relaxed) as i128;
        (base + skew).max(0) as u64
    }

    fn sleep_ns(&self, _duration_ns: u64) {
        // In the discrete-event simulator, nodes schedule timer events rather than blocking threads.
    }
}

/// Fault configuration for `SimDisk`.
#[derive(Debug, Clone, Default)]
pub struct DiskFaultConfig {
    /// Probability [0, 1] that an un-fsynced file experiences a torn write on crash instead of full drop.
    pub torn_write_on_crash_prob: f64,
    /// Probability [0, 1] of a single-byte bit-flip when reading or crashing.
    pub bit_flip_prob: f64,
}

/// Simulated disk separating volatile page-cache (`pending`) from durable sectors (`durable`).
/// Uses `BTreeMap` to guarantee deterministic iteration order.
#[derive(Debug, Clone)]
pub struct SimDisk {
    pub durable: BTreeMap<String, Vec<u8>>,
    pub pending: BTreeMap<String, Vec<u8>>,
    pub fault_config: DiskFaultConfig,
    pub fsync_count: u64,
    pub write_count: u64,
}

impl SimDisk {
    pub fn new(fault_config: DiskFaultConfig) -> Self {
        Self {
            durable: BTreeMap::new(),
            pending: BTreeMap::new(),
            fault_config,
            fsync_count: 0,
            write_count: 0,
        }
    }

    /// Simulate a sudden power loss / node crash:
    /// - Any un-fsynced writes in `pending` are either lost (reverted to `durable`)
    ///   or partially written as a torn write (prefix of new bytes + old/zero bytes).
    pub fn crash(&mut self, rng: &mut SimRng) {
        let keys: Vec<String> = self.pending.keys().cloned().collect();
        for key in keys {
            let pending_bytes = match self.pending.get(&key) {
                Some(b) => b.clone(),
                None => continue,
            };
            let durable_bytes = self.durable.get(&key).cloned();

            let is_dirty = match &durable_bytes {
                Some(d) => d != &pending_bytes,
                None => true,
            };

            if is_dirty && !pending_bytes.is_empty() && rng.gen_bool(self.fault_config.torn_write_on_crash_prob) {
                // Torn write: only a random prefix of pending_bytes made it to platters.
                let split = if pending_bytes.len() > 1 {
                    rng.gen_range(1, pending_bytes.len() as u64) as usize
                } else {
                    1
                };
                let mut torn = pending_bytes[..split].to_vec();
                if let Some(d) = durable_bytes {
                    if d.len() > split {
                        torn.extend_from_slice(&d[split..]);
                    }
                }
                self.durable.insert(key.clone(), torn);
            }
        }
        // Reset volatile page cache to durable state.
        self.pending = self.durable.clone();
    }

    /// Inject a bit-flip corruption at a deterministic random byte in `file`.
    pub fn corrupt_file(&mut self, file: &str, rng: &mut SimRng) -> bool {
        if let Some(buf) = self.durable.get_mut(file) {
            if !buf.is_empty() {
                let idx = rng.gen_range(0, buf.len() as u64) as usize;
                let bit = 1u8 << (rng.gen_range(0, 8) as u8);
                buf[idx] ^= bit;
                self.pending.insert(file.to_string(), buf.clone());
                return true;
            }
        }
        false
    }
}

impl Disk for SimDisk {
    fn write_at(&mut self, file: &str, offset: u64, data: &[u8]) -> Result<(), DiskError> {
        self.write_count += 1;
        let buf = self.pending.entry(file.to_string()).or_default();
        let end = offset as usize + data.len();
        if buf.len() < end {
            buf.resize(end, 0);
        }
        buf[offset as usize..end].copy_from_slice(data);
        Ok(())
    }

    fn append(&mut self, file: &str, data: &[u8]) -> Result<u64, DiskError> {
        self.write_count += 1;
        let buf = self.pending.entry(file.to_string()).or_default();
        let offset = buf.len() as u64;
        buf.extend_from_slice(data);
        Ok(offset)
    }

    fn read_all(&self, file: &str) -> Result<Vec<u8>, DiskError> {
        self.pending
            .get(file)
            .cloned()
            .ok_or_else(|| DiskError::NotFound(file.to_string()))
    }

    fn fsync(&mut self, file: &str) -> Result<(), DiskError> {
        self.fsync_count += 1;
        if let Some(data) = self.pending.get(file).cloned() {
            self.durable.insert(file.to_string(), data);
            Ok(())
        } else {
            Err(DiskError::NotFound(file.to_string()))
        }
    }

    fn truncate(&mut self, file: &str, len: u64) -> Result<(), DiskError> {
        let buf = self
            .pending
            .get_mut(file)
            .ok_or_else(|| DiskError::NotFound(file.to_string()))?;
        buf.truncate(len as usize);
        Ok(())
    }

    fn atomic_rename(&mut self, from: &str, to: &str) -> Result<(), DiskError> {
        let data = self
            .pending
            .remove(from)
            .ok_or_else(|| DiskError::NotFound(from.to_string()))?;
        self.pending.insert(to.to_string(), data.clone());
        // Atomic rename in POSIX/Raft metadata updates is durable when followed/accompanied by dir sync.
        self.durable.remove(from);
        self.durable.insert(to.to_string(), data);
        Ok(())
    }

    fn exists(&self, file: &str) -> bool {
        self.pending.contains_key(file)
    }

    fn remove(&mut self, file: &str) -> Result<(), DiskError> {
        self.pending.remove(file);
        self.durable.remove(file);
        Ok(())
    }
}

/// Outbox-backed simulated network handle passed to nodes during a step.
/// Messages pushed here are drained by the discrete-event scheduler.
#[derive(Debug, Default)]
pub struct SimOutbox {
    pub messages: std::sync::Mutex<Vec<(NodeId, NodeId, Vec<u8>)>>,
}

impl SimOutbox {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn drain(&self) -> Vec<(NodeId, NodeId, Vec<u8>)> {
        let mut guard = self.messages.lock().unwrap();
        std::mem::take(&mut *guard)
    }
}

impl super::Network for SimOutbox {
    fn send(&self, from: NodeId, to: NodeId, payload: Vec<u8>) {
        self.messages.lock().unwrap().push((from, to, payload));
    }
}
