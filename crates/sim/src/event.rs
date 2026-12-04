//! Events, client batches and the deterministic discrete-event queue.
//!
//! Events are ordered by `(due_monotonic_ms, seq)`. The sequence number is
//! assigned when an event is inserted, so events due at the same simulated
//! millisecond are delivered in insertion order. Nothing in this module reads a
//! wall clock or a random source.

use std::cmp::{Ordering, Reverse};
use std::collections::BinaryHeap;

use aggbalancer_core::{AckMode, NodeId, ShardId, StreamName, TenantId, shard_for};
use aggbalancer_objstore::Operation;

use crate::model::OwnerInfo;

pub type EventId = u64;
pub type BatchId = u64;
pub type ClientId = u64;

/// One event in the simulated workload.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct WorkloadEvent {
    /// Stable event id; the model deduplicates retries by this id.
    pub id: EventId,
    /// Event time used by the plan engine.
    pub time_ms: i64,
    /// Payload used by the aggregation plan.
    pub value: i64,
}

impl WorkloadEvent {
    pub const fn new(id: EventId, time_ms: i64, value: i64) -> Self {
        Self { id, time_ms, value }
    }
}

/// A client batch. Every event in a batch belongs to the same tenant/stream and
/// therefore to the same shard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ClientBatch {
    pub id: BatchId,
    pub client: ClientId,
    pub tenant: TenantId,
    pub stream: StreamName,
    pub events: Vec<WorkloadEvent>,
    pub ack_mode: AckMode,
    /// Set when this batch is a client retry of an earlier batch.
    pub retry_of: Option<BatchId>,
}

impl ClientBatch {
    pub fn new(
        id: BatchId,
        client: ClientId,
        tenant: impl Into<TenantId>,
        stream: impl Into<StreamName>,
        events: Vec<WorkloadEvent>,
        ack_mode: AckMode,
    ) -> Self {
        Self {
            id,
            client,
            tenant: tenant.into(),
            stream: stream.into(),
            events,
            ack_mode,
            retry_of: None,
        }
    }

    /// Shard computed by the same hash used by the rest of the cluster.
    pub fn shard(&self, shard_count: u32) -> ShardId {
        shard_for(&self.tenant, &self.stream, shard_count)
    }

    pub fn event_ids(&self) -> impl Iterator<Item = EventId> + '_ {
        self.events.iter().map(|event| event.id)
    }
}

/// Everything the discrete-event queue can deliver.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SimEvent {
    /// A workload batch routed through the normal write path.
    Batch(ClientBatch),
    /// Re-deliver an earlier batch with the same event ids.
    DuplicateRetry { count: u32 },
    /// Crash a node and start its death timer.
    NodeCrash { node: NodeId, dead_after_ms: u64 },
    /// Freeze a node; it may be declared dead and later wake as a zombie.
    NodeSlow {
        node: NodeId,
        dead_after_ms: u64,
        wake_after_ms: u64,
    },
    /// Wake a previously slow/crashed/dead node.
    NodeWake { node: NodeId },
    /// The controller notices that a node has been unresponsive long enough.
    DeclareDead { node: NodeId },
    /// Stop the control plane and start an election timer.
    ControllerCrash { takeover_after_ms: u64 },
    /// A new controller acquires the lease.
    ControllerTakeover,
    /// Object store stops accepting operations.
    StoreOutageBegin { duration_ms: u64 },
    /// Object store becomes available again.
    StoreOutageEnd,
    /// Arm a lost-response fault for the next matching write.
    LostResponseArm { operation: Operation, count: u64 },
    /// A fenced node tries to write with its old incarnation.
    StaleWrite {
        batch: ClientBatch,
        owner: OwnerInfo,
    },
    /// Refresh a node lease in the object store.
    Heartbeat { node: NodeId },
}

impl SimEvent {
    /// Stable short label used by the trace.
    pub fn label(&self) -> &'static str {
        match self {
            Self::Batch(_) => "batch",
            Self::DuplicateRetry { .. } => "duplicate-retry",
            Self::NodeCrash { .. } => "node-crash",
            Self::NodeSlow { .. } => "node-slow",
            Self::NodeWake { .. } => "node-wake",
            Self::DeclareDead { .. } => "declare-dead",
            Self::ControllerCrash { .. } => "controller-crash",
            Self::ControllerTakeover => "controller-takeover",
            Self::StoreOutageBegin { .. } => "store-outage-begin",
            Self::StoreOutageEnd => "store-outage-end",
            Self::LostResponseArm { .. } => "lost-response-arm",
            Self::StaleWrite { .. } => "stale-write",
            Self::Heartbeat { .. } => "heartbeat",
        }
    }
}

/// One entry in the priority queue.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScheduledEvent {
    pub due_ms: u64,
    pub seq: u64,
    pub event: SimEvent,
}

impl Ord for ScheduledEvent {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.due_ms, self.seq).cmp(&(other.due_ms, other.seq))
    }
}

impl PartialOrd for ScheduledEvent {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// A stable discrete-event queue.
#[derive(Clone, Debug, Default)]
pub struct EventQueue {
    heap: BinaryHeap<Reverse<ScheduledEvent>>,
    next_seq: u64,
}

impl EventQueue {
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts an event and returns its sequence number.
    pub fn push(&mut self, due_ms: u64, event: SimEvent) -> u64 {
        let seq = self.next_seq;
        self.next_seq = self.next_seq.saturating_add(1);
        self.heap
            .push(Reverse(ScheduledEvent { due_ms, seq, event }));
        seq
    }

    pub fn pop(&mut self) -> Option<ScheduledEvent> {
        self.heap.pop().map(|Reverse(event)| event)
    }

    pub fn peek(&self) -> Option<&ScheduledEvent> {
        self.heap.peek().map(|Reverse(event)| event)
    }

    pub fn peek_due_ms(&self) -> Option<u64> {
        self.peek().map(|event| event.due_ms)
    }

    pub fn len(&self) -> usize {
        self.heap.len()
    }

    pub fn is_empty(&self) -> bool {
        self.heap.is_empty()
    }

    pub fn clear(&mut self) {
        self.heap.clear();
    }
}
