//! The fault library.
//!
//! Every fault is a scheduled event. A fault never sleeps inline: it enqueues
//! its own follow-up events (for example a zombie schedules a death declaration
//! and a later wake), which keeps the simulation on the fake clock and makes
//! replay deterministic.
//!
//! Faults are parameterised by the scenario and delivered through [`Sim`].
//! Random choices such as which node to hit or when within a fault window the
//! fault fires are made by the simulation's seeded [`rand::rngs::StdRng`]; the
//! fault records below store the resolved values.

use aggbalancer_core::NodeId;
use aggbalancer_objstore::Operation;

/// A configurable fault.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FaultKind {
    /// Crash a node. The controller declares it dead after `dead_after_ms`.
    NodeCrash { node: NodeId, dead_after_ms: u64 },
    /// Freeze a node, let it be declared dead, then wake it as a zombie with a
    /// new incarnation. The old incarnation is fenced.
    ZombieNode {
        node: NodeId,
        dead_after_ms: u64,
        wake_after_ms: u64,
    },
    /// Stop the controller lease holder; another node takes over after
    /// `takeover_after_ms`.
    ControllerCrash { takeover_after_ms: u64 },
    /// Fail every object-store operation for a window of simulated time.
    StoreOutage { duration_ms: u64 },
    /// Make the next `count` matching writes commit but report an error.
    LostResponse { operation: Operation, count: u64 },
    /// Re-send an earlier client batch with the same event ids.
    DuplicateRetry { count: u32 },
}

impl FaultKind {
    pub const fn name(&self) -> &'static str {
        match self {
            Self::NodeCrash { .. } => "node-crash",
            Self::ZombieNode { .. } => "zombie-node",
            Self::ControllerCrash { .. } => "controller-crash",
            Self::StoreOutage { .. } => "store-outage",
            Self::LostResponse { .. } => "lost-response",
            Self::DuplicateRetry { .. } => "duplicate-retry",
        }
    }
}

/// A fault pinned to a simulated time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScheduledFault {
    pub at_ms: u64,
    pub kind: FaultKind,
}

impl ScheduledFault {
    pub const fn new(at_ms: u64, kind: FaultKind) -> Self {
        Self { at_ms, kind }
    }
}

/// What actually happened. Test scenarios assert this is non-empty, and it is
/// included in the trace-derived diagnostics.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FaultRecord {
    pub at_ms: u64,
    pub kind: FaultKind,
    pub detail: String,
}
