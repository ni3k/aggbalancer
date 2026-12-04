//! Deterministic multi-node simulation harness.
//!
//! # What this crate provides
//!
//! * [`Sim`] — a single-process cluster driven by a [`FakeClock`], a stable
//!   `(due_ms, seq)` discrete-event queue, a seeded [`rand::rngs::StdRng`] and a
//!   [`MemoryStore`] wrapped in [`FaultyStore`].
//! * [`ClusterModel`] — the abstraction the simulator drives. The model-level
//!   implementation is [`ModelCluster`]; issue #16 can plug in the real shard
//!   lifecycle by implementing the same trait.
//! * [`FaultKind`] / [`ScheduledFault`] — crash, zombie, controller crash,
//!   store outage, lost response and duplicate-retry faults. Every fault is a
//!   scheduled event, never an inline sleep.
//! * [`InvariantChecker`] — the four architecture invariants, checked after
//!   every step.
//! * [`Scenario`] — workload + faults + run + [`SimReport`].
//!
//! # Determinism
//!
//! A run is a pure function of `(seed, ScenarioConfig)` (and the model
//! configuration). There is no wall clock, no real sleep and no unseeded
//! randomness. The same seed produces the same workload, the same fault times,
//! the same decisions and therefore the same [`Sim::trace_hash`].
//!
//! # Invariants before and after #16
//!
//! Until the real shard lifecycle lands, all four invariants are evaluated on
//! the model:
//!
//! * #1 acknowledged events are present in the model event ledger;
//! * #2 writer accepts are grouped by `(shard, ring epoch)` so a hand-over is
//!   fine but two concurrent writers in one epoch are not;
//! * #3 the model rebuilds shard state from snapshot + WAL tail and compares it
//!   with a from-scratch replay using the real `aggbalancer-plan` engine;
//! * #4 every takeover's replay event/byte counts are compared with the
//!   configured [`ReplayBudget`].
//!
//! In #16 the same [`InvariantModel`] trait binds these checks to real shard
//! state, manifest epochs and the real recovery path. The checker API and the
//! accounting rules do not change.

pub mod error;
pub mod event;
pub mod fault;
pub mod invariant;
pub mod model;
pub mod node;
pub mod scenario;
pub mod sim;
pub mod trace;

pub use error::{Result, SimError};
pub use event::{
    BatchId, ClientBatch, ClientId, EventId, EventQueue, ScheduledEvent, SimEvent, WorkloadEvent,
};
pub use fault::{FaultKind, FaultRecord, ScheduledFault};
pub use invariant::{
    AckRecord, InvariantChecker, InvariantKind, InvariantModel, InvariantReport, InvariantResult,
    RecoveryCheck, ReplayBudget, ReplayRecord, StreamingInvariantChecker, WriterAccept, WriterId,
};
pub use model::{
    BatchOutcome, ClusterModel, DeadOutcome, ModelCluster, ModelConfig, OwnerInfo, ShardMove,
    WakeKind, WakeOutcome,
};
pub use node::{Node, NodeState};
pub use scenario::{Scenario, ScenarioConfig, ScenarioFault};
pub use sim::{
    RunSummary, Sim, SimBatchId, SimConfig, SimReport, StepReport, StoreFailure, StoreFailureKind,
    WorkloadConfig, acknowledged_by, batch_events, node_ids,
};
pub use trace::{TraceEntry, TraceKind, hash_trace};
