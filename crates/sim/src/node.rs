//! Per-node model state.
//!
//! This is intentionally a data-only type: the behaviour lives behind
//! [`crate::model::ClusterModel`], so issue #16 can replace the model-level
//! lifecycle with the real shard lifecycle without changing the simulator or
//! the invariant checker.

use std::collections::BTreeSet;

use aggbalancer_core::{Incarnation, NodeId, ShardId};

use crate::event::EventId;

/// Lifecycle state of a node in the simulation.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum NodeState {
    /// Serving normally.
    Alive,
    /// Slow or partitioned. It is still in the ring but is not serving.
    Slow,
    /// Crashed. It may still be in the ring until the controller notices.
    Crashed,
    /// Removed from the ring by the controller and fenced.
    Dead,
}

impl NodeState {
    /// Only an alive node may accept a write.
    pub const fn accepts_writes(self) -> bool {
        matches!(self, Self::Alive)
    }

    pub const fn is_unhealthy(self) -> bool {
        matches!(self, Self::Slow | Self::Crashed)
    }
}

/// One simulated node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Node {
    pub id: NodeId,
    /// Incremented every time a dead node starts again.
    pub incarnation: Incarnation,
    pub state: NodeState,
    /// Shards assigned to this node by the current assignment.
    pub owned_shards: BTreeSet<ShardId>,
    /// Event ids this node has acknowledged. Kept per node as required by the
    /// harness contract; the global model also keeps the authoritative ledger.
    pub acknowledged: BTreeSet<EventId>,
    /// When the node became slow/crashed, on the fake monotonic clock.
    pub unhealthy_since_ms: Option<u64>,
}

impl Node {
    pub fn new(id: impl Into<NodeId>, incarnation: Incarnation) -> Self {
        Self {
            id: id.into(),
            incarnation,
            state: NodeState::Alive,
            owned_shards: BTreeSet::new(),
            acknowledged: BTreeSet::new(),
            unhealthy_since_ms: None,
        }
    }
}
