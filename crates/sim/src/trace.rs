//! Ordered event/decision trace and its deterministic hash.

use xxhash_rust::xxh3::Xxh3;

/// Broad category of a trace entry. The numeric value is part of the hash, so
/// do not reorder existing variants.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum TraceKind {
    SimStart = 0,
    EventScheduled = 1,
    EventDelivered = 2,
    BatchAccepted = 3,
    BatchAcked = 4,
    BatchRejected = 5,
    Duplicate = 6,
    Fault = 7,
    NodeState = 8,
    Rebalance = 9,
    Recovery = 10,
    StoreFault = 11,
    Invariant = 12,
    Controller = 13,
    Workload = 14,
}

/// One ordered trace entry.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TraceEntry {
    pub at_ms: u64,
    pub seq: u64,
    pub kind: TraceKind,
    pub detail: String,
}

/// Computes a stable 64-bit hash over the ordered trace.
pub fn hash_trace(entries: &[TraceEntry]) -> u64 {
    let mut hasher = Xxh3::new();
    for entry in entries {
        hasher.update(&entry.at_ms.to_le_bytes());
        hasher.update(&entry.seq.to_le_bytes());
        hasher.update(&[entry.kind as u8]);
        hasher.update(&(entry.detail.len() as u64).to_le_bytes());
        hasher.update(entry.detail.as_bytes());
    }
    hasher.digest()
}
