pub mod real;
pub mod sim;

use std::fmt;

/// Virtual or real timestamp in nanoseconds.
pub type SimTime = u64;

/// Unique identifier for a cluster node.
pub type NodeId = u64;

/// Abstract clock interface. Production uses monotonic/wall time; simulation uses virtual time + skew.
pub trait Clock: Send + Sync {
    fn now_ns(&self) -> SimTime;
    fn sleep_ns(&self, duration_ns: u64);
}

/// Abstract network interface. Production uses TCP; simulation uses a fault-injecting virtual network.
pub trait Network: Send + Sync {
    fn send(&self, from: NodeId, to: NodeId, payload: Vec<u8>);
    fn broadcast(&self, from: NodeId, peers: &[NodeId], payload: Vec<u8>) {
        for &peer in peers {
            if peer != from {
                self.send(from, peer, payload.clone());
            }
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiskError {
    NotFound(String),
    Corrupted(String),
    Io(String),
}

impl fmt::Display for DiskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DiskError::NotFound(p) => write!(f, "file not found: {p}"),
            DiskError::Corrupted(m) => write!(f, "disk corruption: {m}"),
            DiskError::Io(m) => write!(f, "disk i/o error: {m}"),
        }
    }
}

impl std::error::Error for DiskError {}

/// Abstract durable storage interface.
/// Simulation separates buffered (un-fsynced) writes from durable state to model crashes & torn writes.
pub trait Disk: Send + Sync {
    fn write_at(&mut self, file: &str, offset: u64, data: &[u8]) -> Result<(), DiskError>;
    fn append(&mut self, file: &str, data: &[u8]) -> Result<u64, DiskError>;
    fn read_all(&self, file: &str) -> Result<Vec<u8>, DiskError>;
    fn fsync(&mut self, file: &str) -> Result<(), DiskError>;
    fn truncate(&mut self, file: &str, len: u64) -> Result<(), DiskError>;
    fn atomic_rename(&mut self, from: &str, to: &str) -> Result<(), DiskError>;
    fn exists(&self, file: &str) -> bool;
    fn remove(&mut self, file: &str) -> Result<(), DiskError>;
}

/// Abstract deterministic or OS-backed random number generator.
pub trait Rng: Send + Sync {
    fn next_u64(&mut self) -> u64;

    fn gen_range(&mut self, low: u64, high: u64) -> u64 {
        assert!(low < high, "gen_range requires low < high");
        let span = high - low;
        low + (self.next_u64() % span)
    }

    fn gen_bool(&mut self, probability: f64) -> bool {
        if probability <= 0.0 {
            return false;
        }
        if probability >= 1.0 {
            return true;
        }
        let threshold = (probability * (u64::MAX as f64)) as u64;
        self.next_u64() < threshold
    }
}
