//! Deterministic multi-node simulation harness.
//!
//! # What this crate provides
//!
//! * [`Sim`] — a single-process cluster driven by a [`FakeClock`], a stable
//!   `(due_ms, seq)` discrete-event queue, a seeded [`rand::rngs::StdRng`] and a
//!   [`MemoryStore`] wrapped in [`FaultyStore`].
//! * [`ClusterModel`] — the abstraction the simulator drives. The model-level
//!   implementation is [`ModelCluster`]; [`RuntimeCluster`] drives real
//!   `ShardManager` instances over the shared store and fake clock.
//! * [`FaultKind`] / [`ScheduledFault`] — crash, zombie, controller crash,
//!   store outage, lost response and duplicate-retry faults. Every fault is a
//!   scheduled event, never an inline sleep.
//! * [`InvariantChecker`] — the four architecture invariants, checked after
//!   every step.
//! * [`Scenario`] — workload + faults + run + [`SimReport`]. Use
//!   [`Scenario::runtime`] to run the same scenario against real shards.
//!
//! # Determinism
//!
//! A run is a pure function of `(seed, ScenarioConfig)` (and the model
//! configuration). There is no wall clock, no real sleep and no unseeded
//! randomness. The same seed produces the same workload, the same fault times,
//! the same decisions and therefore the same [`Sim::trace_hash`].
//!
//! # Invariants
//!
//! Both implementations expose the same [`InvariantModel`] surface:
//!
//! * #1 acknowledged events are present in shard state. The model checks its
//!   event ledger; [`RuntimeCluster`] compares the real owner's
//!   `engine_snapshot_state()` with a clean replay of every event the runtime
//!   accepted.
//! * #2 writer accepts are grouped by `(shard, manifest epoch)`. The model uses
//!   its ring epoch; the runtime records the epoch returned by the manifest
//!   after each successful append and treats fenced errors as rejections.
//! * #3 recovered state equals a clean replay. The runtime records the real
//!   `recovery_report` and the recovered engine bytes and compares them with a
//!   clean `aggbalancer-plan` replay.
//! * #4 every recovery's replay event/byte counts are compared with the
//!   configured [`ReplayBudget`].
//!
//! The checker API and the accounting rules do not change between the two.

pub mod error;
pub mod event;
pub mod fault;
pub mod invariant;
pub mod model;
pub mod node;
pub mod runtime;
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
    BatchOutcome, ClusterModel, DeadOutcome, ModelCluster, ModelConfig, ModelCounters, OwnerInfo,
    ShardMove, WakeKind, WakeOutcome,
};
pub use node::{Node, NodeState};
pub use runtime::{RuntimeCluster, RuntimeConfig, SimStore};
pub use scenario::{Scenario, ScenarioConfig, ScenarioFault};
pub use sim::{
    RunSummary, Sim, SimBatchId, SimConfig, SimReport, StepReport, StoreFailure, StoreFailureKind,
    WorkloadConfig, acknowledged_by, batch_events, node_ids,
};
pub use trace::{TraceEntry, TraceKind, hash_trace};
