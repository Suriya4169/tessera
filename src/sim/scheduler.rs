use std::cmp::Ordering;
use std::collections::BinaryHeap;

use crate::env::{NodeId, SimTime};

/// Events processed by the single-threaded discrete-event scheduler.
#[derive(Debug, Clone)]
pub enum EventKind {
    PacketDelivery {
        from: NodeId,
        to: NodeId,
        payload: Vec<u8>,
    },
    TimerFired {
        node: NodeId,
        timer_id: u64,
    },
    Fault {
        action: super::faults::FaultAction,
    },
    ClientRequest {
        request_id: u64,
    },
    Custom {
        tag: u64,
    },
}

#[derive(Debug, Clone)]
pub struct ScheduledEvent {
    pub at_ns: SimTime,
    pub seq: u64,
    pub kind: EventKind,
}

impl PartialEq for ScheduledEvent {
    fn eq(&self, other: &Self) -> bool {
        self.at_ns == other.at_ns && self.seq == other.seq
    }
}

impl Eq for ScheduledEvent {}

impl PartialOrd for ScheduledEvent {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for ScheduledEvent {
    fn cmp(&self, other: &Self) -> Ordering {
        // Reverse order for min-heap behavior inside BinaryHeap.
        other
            .at_ns
            .cmp(&self.at_ns)
            .then_with(|| other.seq.cmp(&self.seq))
    }
}

/// Single-threaded deterministic discrete-event queue.
#[derive(Debug, Default)]
pub struct EventScheduler {
    now_ns: SimTime,
    next_seq: u64,
    queue: BinaryHeap<ScheduledEvent>,
}

impl EventScheduler {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn now_ns(&self) -> SimTime {
        self.now_ns
    }

    pub fn schedule(&mut self, at_ns: SimTime, kind: EventKind) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        let clamped_at = at_ns.max(self.now_ns);
        self.queue.push(ScheduledEvent {
            at_ns: clamped_at,
            seq,
            kind,
        });
        seq
    }

    pub fn schedule_after(&mut self, delay_ns: u64, kind: EventKind) -> u64 {
        self.schedule(self.now_ns.saturating_add(delay_ns), kind)
    }

    pub fn pop_next(&mut self) -> Option<ScheduledEvent> {
        let ev = self.queue.pop()?;
        self.now_ns = ev.at_ns;
        Some(ev)
    }

    pub fn peek_time(&self) -> Option<SimTime> {
        self.queue.peek().map(|e| e.at_ns)
    }

    pub fn len(&self) -> usize {
        self.queue.len()
    }

    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }
}
