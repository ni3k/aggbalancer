//! The deterministic simulator.
//!
//! A [`Sim`] owns the only clock ([`FakeClock`]), the seeded random source, the
//! discrete-event queue, the in-memory object store (wrapped in
//! [`FaultyStore`]) and the cluster model. All store operations go through
//! [`FaultyStore`]; the simulator decides, from its own state, whether the next
//! operation is failed or loses its response. No wall clock and no real sleep is
//! used anywhere.

use std::collections::{BTreeMap, BTreeSet};

use aggbalancer_core::{
    AckMode, Clock, FakeClock, NodeId, ObjectMeta, ObjectStore, PutOutcome, ShardId, StoreError,
};
use aggbalancer_objstore::{FaultPlan, FaultyStore, MemoryStore, Operation};
use rand::rngs::StdRng;
use rand::{Rng, RngExt, SeedableRng};

use crate::error::{Result, SimError};
use crate::event::{BatchId, ClientBatch, EventId, EventQueue, SimEvent, WorkloadEvent};
use crate::fault::{FaultKind, FaultRecord, ScheduledFault};
use crate::invariant::{
    InvariantChecker, InvariantReport, ReplayBudget, StreamingInvariantChecker,
};
use crate::model::{
    ClusterModel, DeadOutcome, ModelCluster, ModelConfig, ModelCounters, OwnerInfo, ShardMove,
    WakeKind,
};
use crate::node::Node;
use crate::runtime::RuntimeCluster;
use crate::trace::{TraceEntry, TraceKind, hash_trace};

/// Simulator configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct SimConfig {
    pub shard_count: u32,
    pub node_count: usize,
    /// Seed for the `FaultPlan` handed to `FaultyStore`. The simulator itself
    /// makes all random decisions with its own `StdRng`; this seed keeps the
    /// store wrapper reproducible too.
    pub store_seed: u64,
    pub replay_budget: ReplayBudget,
    pub controller_takeover_ms: u64,
    pub model: ModelConfig,
    pub max_recent_batches: usize,
    pub base_wall_ms: u64,
}

impl Default for SimConfig {
    fn default() -> Self {
        Self {
            shard_count: 256,
            node_count: 4,
            store_seed: 0,
            replay_budget: ReplayBudget::default(),
            controller_takeover_ms: 250,
            model: ModelConfig::default(),
            max_recent_batches: 512,
            base_wall_ms: 1_700_000_000_000,
        }
    }
}

/// Workload generation parameters.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkloadConfig {
    pub events: u64,
    pub tenants: usize,
    pub streams: usize,
    pub start_ms: u64,
    pub interval_ms: u64,
    pub batch_max: usize,
    /// Every Nth batch uses fsync acknowledgement. `None` means every batch
    /// uses the default upload acknowledgement.
    pub fsync_every: Option<u64>,
}

impl Default for WorkloadConfig {
    fn default() -> Self {
        Self {
            events: 10_000,
            tenants: 16,
            streams: 4,
            start_ms: 0,
            interval_ms: 10,
            batch_max: 1,
            fsync_every: None,
        }
    }
}

/// What a single step did.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StepReport {
    pub at_ms: u64,
    pub event: String,
    pub invariants: InvariantReport,
}

/// Summary of a run fragment.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RunSummary {
    pub steps: u64,
    pub sim_time_ms: u64,
    pub invariants: InvariantReport,
    pub idle: bool,
    pub hit_step_limit: bool,
}

/// Final scenario report.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SimReport {
    pub seed: u64,
    pub steps: u64,
    pub sim_time_ms: u64,
    pub events_acked: u64,
    pub events_accepted: u64,
    pub events_duplicate: u64,
    pub events_dropped: u64,
    pub ack_failures: u64,
    pub late_dropped: u64,
    pub faults_applied: u64,
    pub store_failures: u64,
    pub lost_responses: u64,
    pub fenced_writes: u64,
    /// Shards that completed a real snapshot-plus-WAL recovery.
    pub shards_recovered: u64,
    /// Shards whose owner changed (planned handovers and takeovers).
    pub handovers: u64,
    /// Appends rejected by a manifest fence, including zombie writes.
    pub fenced_appends: u64,
    /// WAL records replayed by all real recoveries.
    pub replay_records: u64,
    pub invariant_report: InvariantReport,
    pub trace_hash: u64,
}

impl SimReport {
    pub fn all_invariants_hold(&self) -> bool {
        self.invariant_report.all_ok()
    }
}

/// Why an object-store call failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StoreFailureKind {
    Outage,
    LostResponse,
    Other,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreFailure {
    pub kind: StoreFailureKind,
    pub message: String,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct QuarantinedNode {
    incarnation: aggbalancer_core::Incarnation,
    epoch: aggbalancer_core::Epoch,
    shards: BTreeSet<ShardId>,
}

/// A deterministic, single-process multi-node simulation.
pub struct Sim<M: ClusterModel = ModelCluster> {
    seed: u64,
    config: SimConfig,
    rng: StdRng,
    clock: FakeClock,
    queue: EventQueue,
    store: MemoryStore,
    outage: bool,
    lost: BTreeMap<Operation, u64>,
    model: M,
    trace: Vec<TraceEntry>,
    trace_seq: u64,
    fault_log: Vec<FaultRecord>,
    checker: InvariantChecker,
    streaming_checker: StreamingInvariantChecker,
    last_report: InvariantReport,
    quarantined: BTreeMap<NodeId, QuarantinedNode>,
    steps: u64,
    wal_seq: u64,
    internal_batch_seq: u64,
    dropped_events: u64,
    ack_failures: u64,
    store_failures: u64,
    lost_responses: u64,
    fenced_writes: u64,
    recent_batches: Vec<ClientBatch>,
    last_batch_by_shard: BTreeMap<ShardId, ClientBatch>,
}

impl Sim<ModelCluster> {
    /// Creates a four-node simulator with default configuration.
    pub async fn new(seed: u64) -> Result<Self> {
        Self::with_config(seed, SimConfig::default()).await
    }

    /// Creates a four-node simulator with explicit configuration.
    pub async fn with_config(seed: u64, config: SimConfig) -> Result<Self> {
        let model = ModelCluster::new(config.node_count, config.shard_count, config.model.clone())?;
        Self::with_model(seed, config, model).await
    }
}

impl Sim<RuntimeCluster> {
    /// Creates a four-node simulator backed by real shard managers.
    pub async fn runtime(seed: u64) -> Result<Self> {
        Self::runtime_with_config(seed, SimConfig::default()).await
    }

    /// Creates a real-runtime simulator with explicit configuration.
    pub async fn runtime_with_config(seed: u64, config: SimConfig) -> Result<Self> {
        let model = RuntimeCluster::from_sim_config(&config).await?;
        Self::with_model(seed, config, model).await
    }
}

impl<M: ClusterModel> Sim<M> {
    /// Creates a simulator around an arbitrary [`ClusterModel`]. This is the
    /// extension point used by [`RuntimeCluster`] and by model implementations.
    pub async fn with_model(seed: u64, config: SimConfig, model: M) -> Result<Self> {
        // The real runtime owns the clock its shard managers were built with;
        // the model-level cluster lets the simulator create one.
        let clock = model
            .model_clock()
            .unwrap_or_else(|| FakeClock::new(config.base_wall_ms));
        let checker = InvariantChecker::new(config.replay_budget);
        let streaming_checker = StreamingInvariantChecker::new(config.replay_budget);
        let mut sim = Self {
            seed,
            config,
            rng: StdRng::seed_from_u64(seed),
            clock,
            queue: EventQueue::new(),
            store: MemoryStore::new(),
            outage: false,
            lost: BTreeMap::new(),
            model,
            trace: Vec::new(),
            trace_seq: 0,
            fault_log: Vec::new(),
            checker,
            streaming_checker,
            last_report: InvariantReport { checks: Vec::new() },
            quarantined: BTreeMap::new(),
            steps: 0,
            wal_seq: 0,
            internal_batch_seq: 1 << 40,
            dropped_events: 0,
            ack_failures: 0,
            store_failures: 0,
            lost_responses: 0,
            fenced_writes: 0,
            recent_batches: Vec::new(),
            last_batch_by_shard: BTreeMap::new(),
        };
        sim.last_report = sim.checker.check(&sim.model);
        sim.record_trace(
            TraceKind::SimStart,
            format!(
                "seed={} nodes={} shards={}",
                seed,
                sim.model.nodes().len(),
                sim.model.shard_count()
            ),
        );
        sim.persist_ring().await;
        sim.persist_leases().await;
        Ok(sim)
    }

    pub const fn seed(&self) -> u64 {
        self.seed
    }

    pub fn config(&self) -> &SimConfig {
        &self.config
    }

    pub fn now_ms(&self) -> u64 {
        self.clock.monotonic_millis()
    }

    pub fn wall_millis(&self) -> u64 {
        self.clock.wall_millis()
    }

    pub fn model(&self) -> &M {
        &self.model
    }

    pub fn trace(&self) -> &[TraceEntry] {
        &self.trace
    }

    pub fn fault_log(&self) -> &[FaultRecord] {
        &self.fault_log
    }

    pub fn queue_len(&self) -> usize {
        self.queue.len()
    }

    pub fn is_idle(&self) -> bool {
        self.queue.is_empty()
    }

    /// The simulator owns the seeded RNG. Scenario helpers use this to pick
    /// fault times so that every random choice in a run flows through it.
    pub fn rng_mut(&mut self) -> &mut StdRng {
        &mut self.rng
    }

    pub fn trace_hash(&self) -> u64 {
        hash_trace(&self.trace)
    }

    pub fn last_invariant_report(&self) -> &InvariantReport {
        &self.last_report
    }

    /// Queues an event at an absolute simulated time.
    pub fn schedule_at(&mut self, due_ms: u64, event: SimEvent) -> u64 {
        let due_ms = due_ms.max(self.now_ms());
        let label = event.label();
        let seq = self.queue.push(due_ms, event);
        self.record_trace(
            TraceKind::EventScheduled,
            format!("{label} due={due_ms} seq={seq}"),
        );
        seq
    }

    /// Queues an event after a delay.
    pub fn schedule_in(&mut self, delay_ms: u64, event: SimEvent) -> u64 {
        let due = self.now_ms().saturating_add(delay_ms);
        self.schedule_at(due, event)
    }

    /// Queues one fault from the fault library.
    pub fn schedule_fault(&mut self, fault: ScheduledFault) {
        let at_ms = fault.at_ms.max(self.now_ms());
        let event = match fault.kind {
            FaultKind::NodeCrash {
                node,
                dead_after_ms,
            } => SimEvent::NodeCrash {
                node,
                dead_after_ms,
            },
            FaultKind::ZombieNode {
                node,
                dead_after_ms,
                wake_after_ms,
            } => SimEvent::NodeSlow {
                node,
                dead_after_ms,
                wake_after_ms,
            },
            FaultKind::ControllerCrash { takeover_after_ms } => {
                SimEvent::ControllerCrash { takeover_after_ms }
            }
            FaultKind::StoreOutage { duration_ms } => SimEvent::StoreOutageBegin { duration_ms },
            FaultKind::LostResponse { operation, count } => {
                SimEvent::LostResponseArm { operation, count }
            }
            FaultKind::DuplicateRetry { count } => SimEvent::DuplicateRetry { count },
        };
        self.schedule_at(at_ms, event);
    }

    /// Generates and schedules a seeded workload.
    pub fn schedule_workload(&mut self, config: &WorkloadConfig) -> u64 {
        let tenants = config.tenants.max(1);
        let streams = config.streams.max(1);
        let mut scheduled = 0u64;
        let mut batch_id = 1u64;
        let mut tick = 0u64;

        while scheduled < config.events {
            let tenant_index = self.rng.random_range(0..tenants);
            let stream_index = self.rng.random_range(0..streams);
            let remaining = config.events - scheduled;
            let requested = if config.batch_max <= 1 {
                1
            } else {
                self.rng.random_range(1..=config.batch_max) as u64
            };
            let batch_size = requested.min(remaining).max(1);
            let due_ms = config
                .start_ms
                .saturating_add(tick.saturating_mul(config.interval_ms));

            let mut events = Vec::with_capacity(batch_size as usize);
            for _ in 0..batch_size {
                let event_time_ms = (scheduled as i64).saturating_mul(1_000);
                let value = self.rng.random_range(0..1_000i64);
                events.push(WorkloadEvent::new(
                    scheduled.saturating_add(1),
                    event_time_ms,
                    value,
                ));
                scheduled = scheduled.saturating_add(1);
            }

            let ack_mode = match config.fsync_every {
                Some(every) if every > 0 && batch_id.is_multiple_of(every) => AckMode::Fsync,
                _ => AckMode::Upload,
            };
            let batch = ClientBatch::new(
                batch_id,
                tenant_index as u64 + 1,
                format!("t{tenant_index}"),
                format!("s{stream_index}"),
                events,
                ack_mode,
            );
            self.schedule_at(due_ms, SimEvent::Batch(batch));
            batch_id = batch_id.saturating_add(1);
            tick = tick.saturating_add(1);
        }

        self.record_trace(
            TraceKind::Workload,
            format!(
                "events={} tenants={} streams={} batch_max={}",
                config.events, tenants, streams, config.batch_max
            ),
        );
        scheduled
    }

    /// Advances to the next event, delivers it, applies its follow-up faults and
    /// checks invariants. Returns `None` when the queue is empty.
    pub async fn step(&mut self) -> Result<Option<StepReport>> {
        let Some(scheduled) = self.queue.pop() else {
            return Ok(None);
        };
        let target = scheduled.due_ms.max(self.now_ms());
        self.advance_to(target);
        let label = scheduled.event.label();
        self.record_trace(
            TraceKind::EventDelivered,
            format!("{label} seq={}", scheduled.seq),
        );
        self.handle_event(scheduled.event).await?;
        // Drive per-node uploads, snapshots and fence checks from the event
        // loop. The model-level cluster implements this as a no-op.
        self.model.tick(self.now_ms()).await?;
        self.steps = self.steps.saturating_add(1);

        let report = self.streaming_checker.check(&self.model);
        if !report.all_ok() {
            let detail = report
                .failures()
                .map(|failure| format!("{}: {}", failure.kind.name(), failure.detail))
                .collect::<Vec<_>>()
                .join("; ");
            self.record_trace(TraceKind::Invariant, detail);
        }
        self.last_report = report.clone();
        Ok(Some(StepReport {
            at_ms: self.now_ms(),
            event: label.to_owned(),
            invariants: report,
        }))
    }

    /// Runs every event due at or before `ms`, then advances to `ms`.
    pub async fn run_until(&mut self, ms: u64) -> Result<RunSummary> {
        let mut steps = 0u64;
        while let Some(due) = self.queue.peek_due_ms() {
            if due > ms {
                break;
            }
            if self.step().await?.is_none() {
                break;
            }
            steps = steps.saturating_add(1);
        }
        if self.now_ms() < ms {
            self.advance_to(ms);
            self.last_report = self.streaming_checker.check(&self.model);
        }
        Ok(RunSummary {
            steps,
            sim_time_ms: self.now_ms(),
            invariants: self.last_report.clone(),
            idle: self.queue.is_empty(),
            hit_step_limit: false,
        })
    }

    /// Runs at most `count` events.
    pub async fn run_steps(&mut self, count: u64) -> Result<RunSummary> {
        let mut steps = 0u64;
        while steps < count {
            if self.step().await?.is_none() {
                break;
            }
            steps = steps.saturating_add(1);
        }
        Ok(RunSummary {
            steps,
            sim_time_ms: self.now_ms(),
            invariants: self.last_report.clone(),
            idle: self.queue.is_empty(),
            hit_step_limit: false,
        })
    }

    /// Runs until the queue is empty or `max_steps` is reached.
    pub async fn run_until_idle(&mut self, max_steps: u64) -> Result<RunSummary> {
        let mut steps = 0u64;
        while steps < max_steps {
            if self.step().await?.is_none() {
                break;
            }
            steps = steps.saturating_add(1);
        }
        let exhausted = steps >= max_steps && !self.queue.is_empty();
        if !exhausted {
            // Final upload/fence pass so fsync-acknowledged records reach the
            // object store even when the last workload event was the last tick.
            self.model.finish(self.now_ms()).await?;
            self.last_report = self.streaming_checker.check(&self.model);
        }
        Ok(RunSummary {
            steps,
            sim_time_ms: self.now_ms(),
            invariants: self.last_report.clone(),
            idle: self.queue.is_empty(),
            hit_step_limit: exhausted,
        })
    }

    /// The final report for a scenario.
    pub fn report(&self) -> SimReport {
        let counters: ModelCounters = self.model.model_counters();
        SimReport {
            seed: self.seed,
            steps: self.steps,
            sim_time_ms: self.now_ms(),
            events_acked: self.model.ack_records().len() as u64,
            events_accepted: self.model.state_event_count(),
            events_duplicate: self.model.duplicate_events(),
            events_dropped: self.dropped_events,
            ack_failures: self.ack_failures,
            late_dropped: self.model.total_late_dropped(),
            faults_applied: self.fault_log.len() as u64,
            store_failures: self.store_failures.saturating_add(counters.store_failures),
            lost_responses: self.lost_responses.saturating_add(counters.lost_responses),
            fenced_writes: self.fenced_writes,
            shards_recovered: counters.shards_recovered,
            handovers: counters.handovers,
            fenced_appends: counters.fenced_appends,
            replay_records: counters.replay_records,
            invariant_report: self.checker.check(&self.model),
            trace_hash: self.trace_hash(),
        }
    }

    fn advance_to(&mut self, target_ms: u64) {
        let now = self.now_ms();
        if target_ms > now {
            self.clock.advance(target_ms - now);
        }
    }

    fn record_trace(&mut self, kind: TraceKind, detail: impl Into<String>) {
        let seq = self.trace_seq;
        self.trace_seq = self.trace_seq.saturating_add(1);
        self.trace.push(TraceEntry {
            at_ms: self.now_ms(),
            seq,
            kind,
            detail: detail.into(),
        });
    }

    async fn handle_event(&mut self, event: SimEvent) -> Result<()> {
        match event {
            SimEvent::Batch(batch) => self.deliver_batch(batch, false).await,
            SimEvent::DuplicateRetry { count } => self.handle_duplicate_retry(count).await,
            SimEvent::NodeCrash {
                node,
                dead_after_ms,
            } => {
                self.handle_node_crash(node, dead_after_ms).await;
                Ok(())
            }
            SimEvent::NodeSlow {
                node,
                dead_after_ms,
                wake_after_ms,
            } => {
                self.handle_node_slow(node, dead_after_ms, wake_after_ms)
                    .await;
                Ok(())
            }
            SimEvent::NodeWake { node } => self.handle_node_wake(node).await,
            SimEvent::DeclareDead { node } => self.handle_declare_dead(node).await,
            SimEvent::ControllerCrash { takeover_after_ms } => {
                self.handle_controller_crash(takeover_after_ms).await;
                Ok(())
            }
            SimEvent::ControllerTakeover => self.handle_controller_takeover().await,
            SimEvent::StoreOutageBegin { duration_ms } => {
                self.handle_store_outage_begin(duration_ms);
                Ok(())
            }
            SimEvent::StoreOutageEnd => {
                self.outage = false;
                self.model.set_store_outage(false);
                self.record_trace(TraceKind::StoreFault, "store outage ended");
                Ok(())
            }
            SimEvent::LostResponseArm { operation, count } => {
                self.handle_lost_response_arm(operation, count);
                Ok(())
            }
            SimEvent::StaleWrite { batch, owner } => self.handle_stale_write(batch, owner).await,
            SimEvent::Heartbeat { node } => self.handle_heartbeat(node).await,
        }
    }

    async fn deliver_batch(&mut self, batch: ClientBatch, is_retry: bool) -> Result<()> {
        let shard = batch.shard(self.model.shard_count());
        let Some(owner) = self.model.owner_info(shard) else {
            self.dropped_events = self
                .dropped_events
                .saturating_add(batch.events.len() as u64);
            self.record_trace(
                TraceKind::BatchRejected,
                format!("batch={} shard={shard} no live owner", batch.id),
            );
            return Ok(());
        };

        // The model-level cluster relies on the simulator's WAL-shaped store
        // write to decide whether an upload-acknowledged batch may be acked.
        // The real runtime writes through `ShardManager::append` itself.
        let acked = if self.model.handles_durability() {
            true
        } else {
            let key = format!(
                "wal/{}/{}/{}",
                owner.node, owner.incarnation.0, self.wal_seq
            );
            self.wal_seq = self.wal_seq.saturating_add(1);
            let payload = encode_batch(&batch);
            let store_ok = self.store_put(&key, payload).await.is_ok();
            match batch.ack_mode {
                AckMode::Fsync => true,
                AckMode::Upload => store_ok,
            }
        };
        let outcome = self
            .model
            .record_batch(&batch, owner, acked, self.now_ms())
            .await?;

        if outcome.rejected {
            self.dropped_events = self
                .dropped_events
                .saturating_add(batch.events.len() as u64);
            if is_retry {
                self.fenced_writes = self.fenced_writes.saturating_add(1);
            }
            self.record_trace(
                TraceKind::BatchRejected,
                format!(
                    "batch={} shard={shard} rejected: {}",
                    batch.id,
                    outcome.reason.as_deref().unwrap_or("unknown")
                ),
            );
            return Ok(());
        }

        if outcome.accepted {
            self.remember_batch(shard, batch.clone());
            self.record_trace(
                TraceKind::BatchAccepted,
                format!(
                    "batch={} shard={shard} unique={} duplicate={}",
                    batch.id, outcome.unique_events, outcome.duplicate_events
                ),
            );
            if is_retry || outcome.duplicate_events > 0 {
                self.record_trace(
                    TraceKind::Duplicate,
                    format!(
                        "batch={} shard={shard} duplicate={}",
                        batch.id, outcome.duplicate_events
                    ),
                );
            }
        }

        if acked {
            self.record_trace(
                TraceKind::BatchAcked,
                format!(
                    "batch={} shard={shard} acked={}",
                    batch.id, outcome.newly_acked
                ),
            );
        } else if outcome.accepted {
            self.ack_failures = self.ack_failures.saturating_add(batch.events.len() as u64);
            self.record_trace(
                TraceKind::BatchRejected,
                format!(
                    "batch={} shard={shard} accepted but not acknowledged",
                    batch.id
                ),
            );
        }
        Ok(())
    }

    fn remember_quarantine(&mut self, node: &NodeId) {
        let entry = self.model.node(node).map(|view| QuarantinedNode {
            incarnation: view.incarnation,
            epoch: self.model.ring().version,
            shards: view.owned_shards.clone(),
        });
        if let Some(entry) = entry {
            self.quarantined.entry(node.clone()).or_insert(entry);
        }
    }

    fn remember_batch(&mut self, shard: ShardId, batch: ClientBatch) {
        self.last_batch_by_shard.insert(shard, batch.clone());
        self.recent_batches.push(batch);
        let cap = self.config.max_recent_batches.max(1);
        if self.recent_batches.len() > cap {
            let excess = self.recent_batches.len() - cap;
            self.recent_batches.drain(0..excess);
        }
    }

    async fn handle_duplicate_retry(&mut self, count: u32) -> Result<()> {
        self.fault_log.push(FaultRecord {
            at_ms: self.now_ms(),
            kind: FaultKind::DuplicateRetry { count },
            detail: "client re-sent an earlier batch".to_owned(),
        });
        self.record_trace(TraceKind::Fault, format!("duplicate-retry count={count}"));
        for _ in 0..count {
            let Some(original) = self.recent_batches.last().cloned() else {
                self.record_trace(TraceKind::Duplicate, "duplicate-retry had no batch");
                break;
            };
            let mut retry = original.clone();
            retry.id = self.internal_batch_seq;
            self.internal_batch_seq = self.internal_batch_seq.saturating_add(1);
            retry.retry_of = Some(original.id);
            self.deliver_batch(retry, true).await?;
        }
        Ok(())
    }

    async fn handle_node_crash(&mut self, node: NodeId, dead_after_ms: u64) {
        let now = self.now_ms();
        let was_controller = self.model.controller() == Some(&node);
        if !self.model.crash_node(&node, now) {
            self.record_trace(
                TraceKind::NodeState,
                format!("node={node} crash ignored in current state"),
            );
            return;
        }
        self.remember_quarantine(&node);
        self.fault_log.push(FaultRecord {
            at_ms: now,
            kind: FaultKind::NodeCrash {
                node: node.clone(),
                dead_after_ms,
            },
            detail: "node crashed".to_owned(),
        });
        self.record_trace(TraceKind::NodeState, format!("node={node} crashed"));
        if was_controller {
            self.model.set_controller(None);
            self.record_trace(
                TraceKind::Controller,
                format!("controller {node} lost with node crash"),
            );
            self.schedule_in(
                self.config.controller_takeover_ms,
                SimEvent::ControllerTakeover,
            );
        }
        self.schedule_in(dead_after_ms, SimEvent::DeclareDead { node });
    }

    async fn handle_node_slow(&mut self, node: NodeId, dead_after_ms: u64, wake_after_ms: u64) {
        let now = self.now_ms();
        if !self.model.slow_node(&node, now) {
            self.record_trace(
                TraceKind::NodeState,
                format!("node={node} slow ignored in current state"),
            );
            return;
        }
        self.remember_quarantine(&node);
        self.fault_log.push(FaultRecord {
            at_ms: now,
            kind: FaultKind::ZombieNode {
                node: node.clone(),
                dead_after_ms,
                wake_after_ms,
            },
            detail: "node became slow".to_owned(),
        });
        self.record_trace(TraceKind::NodeState, format!("node={node} slow"));
        self.schedule_in(dead_after_ms, SimEvent::DeclareDead { node: node.clone() });
        self.schedule_in(wake_after_ms, SimEvent::NodeWake { node });
    }

    async fn handle_node_wake(&mut self, node: NodeId) -> Result<()> {
        let now = self.now_ms();
        let previous_epoch = self.model.ring().version;
        let previous = self
            .model
            .node(&node)
            .ok_or_else(|| SimError::Model(format!("unknown node {node}")))?;
        let quarantine = self.quarantined.remove(&node);
        let old_incarnation = quarantine
            .as_ref()
            .map_or(previous.incarnation, |entry| entry.incarnation);
        let old_epoch = quarantine
            .as_ref()
            .map_or(previous_epoch, |entry| entry.epoch);
        let old_shards = quarantine
            .as_ref()
            .map(|entry| entry.shards.clone())
            .unwrap_or_else(|| previous.owned_shards.clone());
        let outcome = self.model.wake_node(&node, now).await?;
        self.fault_log.push(FaultRecord {
            at_ms: now,
            kind: FaultKind::ZombieNode {
                node: node.clone(),
                dead_after_ms: 0,
                wake_after_ms: 0,
            },
            detail: format!("node woke: {:?}", outcome.kind),
        });
        self.record_trace(
            TraceKind::NodeState,
            format!("node={node} woke: {:?}", outcome.kind),
        );
        if outcome.kind == WakeKind::Restarted {
            let stale = old_shards
                .iter()
                .find_map(|shard| self.last_batch_by_shard.get(shard).cloned());
            if let Some(batch) = stale {
                self.schedule_in(
                    1,
                    SimEvent::StaleWrite {
                        batch,
                        owner: OwnerInfo {
                            node: node.clone(),
                            incarnation: old_incarnation,
                            epoch: old_epoch,
                        },
                    },
                );
            }
        }
        self.persist_moves(&outcome.moves).await;
        Ok(())
    }

    async fn handle_declare_dead(&mut self, node: NodeId) -> Result<()> {
        if self.model.controller().is_none() {
            self.record_trace(
                TraceKind::Controller,
                format!("no controller; deferring death declaration for {node}"),
            );
            self.schedule_in(
                self.config.controller_takeover_ms.max(1),
                SimEvent::DeclareDead { node },
            );
            return Ok(());
        }
        self.remember_quarantine(&node);
        let outcome: DeadOutcome = self.model.declare_dead(&node, self.now_ms()).await?;
        if !outcome.declared {
            return Ok(());
        }
        self.record_trace(
            TraceKind::NodeState,
            format!(
                "node={node} declared dead, moved {} shards",
                outcome.moves.len()
            ),
        );
        if outcome.was_controller {
            self.schedule_in(
                self.config.controller_takeover_ms,
                SimEvent::ControllerTakeover,
            );
        }
        self.persist_moves(&outcome.moves).await;
        Ok(())
    }

    async fn handle_controller_crash(&mut self, takeover_after_ms: u64) {
        let now = self.now_ms();
        let previous = self.model.take_controller();
        if let Some(previous) = previous {
            // Controller liveness is deliberately model-level: crashing the
            // controller stops the control plane but does not change the ring
            // or node membership. Another live node acquires the lease after
            // the takeover delay; shard ownership is unchanged.
            self.fault_log.push(FaultRecord {
                at_ms: now,
                kind: FaultKind::ControllerCrash { takeover_after_ms },
                detail: format!("controller {previous} stopped"),
            });
            self.record_trace(
                TraceKind::Controller,
                format!("controller {previous} crashed"),
            );
            self.schedule_in(takeover_after_ms, SimEvent::ControllerTakeover);
        } else {
            self.record_trace(TraceKind::Controller, "controller crash with no holder");
        }
    }

    async fn handle_controller_takeover(&mut self) -> Result<()> {
        if self.model.controller().is_some() {
            return Ok(());
        }
        if let Some(elected) = self.model.elect_controller() {
            self.record_trace(
                TraceKind::Controller,
                format!("controller elected: {elected}"),
            );
            let key = "cluster/controller";
            let _ = self
                .store_put(key, elected.as_ref().as_bytes().to_vec())
                .await;
        }
        Ok(())
    }

    fn handle_store_outage_begin(&mut self, duration_ms: u64) {
        self.outage = true;
        self.model.set_store_outage(true);
        self.fault_log.push(FaultRecord {
            at_ms: self.now_ms(),
            kind: FaultKind::StoreOutage { duration_ms },
            detail: "object store unavailable".to_owned(),
        });
        self.record_trace(
            TraceKind::Fault,
            format!("store outage begins for {duration_ms}ms"),
        );
        self.schedule_in(duration_ms, SimEvent::StoreOutageEnd);
    }

    fn handle_lost_response_arm(&mut self, operation: Operation, count: u64) {
        let entry = self.lost.entry(operation).or_insert(0);
        *entry = entry.saturating_add(count);
        self.model.arm_lost_response(operation, count);
        self.fault_log.push(FaultRecord {
            at_ms: self.now_ms(),
            kind: FaultKind::LostResponse { operation, count },
            detail: "armed lost response".to_owned(),
        });
        self.record_trace(
            TraceKind::Fault,
            format!("lost-response armed for {operation:?} count={count}"),
        );
    }

    async fn handle_stale_write(&mut self, batch: ClientBatch, owner: OwnerInfo) -> Result<()> {
        let outcome = self
            .model
            .record_batch(&batch, owner.clone(), false, self.now_ms())
            .await?;
        if outcome.rejected {
            self.fenced_writes = self.fenced_writes.saturating_add(1);
            self.record_trace(
                TraceKind::BatchRejected,
                format!(
                    "stale writer {}/{} fenced for batch {}",
                    owner.node, owner.incarnation.0, batch.id
                ),
            );
        }
        Ok(())
    }

    async fn handle_heartbeat(&mut self, node: NodeId) -> Result<()> {
        let Some(view) = self.model.node(&node) else {
            return Ok(());
        };
        if view.state.accepts_writes() {
            let key = format!("nodes/{node}/lease");
            let data = format!(
                "incarnation={} state={:?} at={}",
                view.incarnation.0,
                view.state,
                self.now_ms()
            )
            .into_bytes();
            let _ = self.store_put(&key, data).await;
        }
        Ok(())
    }

    async fn persist_ring(&mut self) {
        let members = self
            .model
            .ring()
            .members
            .iter()
            .map(|member| format!("{}:{:?}:{}", member.id, member.state, member.incarnation.0))
            .collect::<Vec<_>>()
            .join(",");
        let data = format!(
            "version={} shards={} members={members}",
            self.model.ring().version.0,
            self.model.ring().shard_count
        )
        .into_bytes();
        let _ = self.store_put("cluster/ring", data).await;
    }

    async fn persist_leases(&mut self) {
        let leases: Vec<(NodeId, Vec<u8>)> = self
            .model
            .nodes()
            .iter()
            .map(|node| {
                (
                    node.id.clone(),
                    format!(
                        "incarnation={} state={:?} at={}",
                        node.incarnation.0,
                        node.state,
                        self.now_ms()
                    )
                    .into_bytes(),
                )
            })
            .collect();
        for (node, data) in leases {
            let key = format!("nodes/{node}/lease");
            let _ = self.store_put(&key, data).await;
        }
    }

    async fn persist_moves(&mut self, moves: &[ShardMove]) {
        for moved in moves {
            let key = format!("shards/{}/manifest", moved.shard);
            let data = format!(
                "shard={} owner={} epoch={}",
                moved.shard, moved.to, moved.epoch.0
            )
            .into_bytes();
            let _ = self.store_put(&key, data).await;
            self.record_trace(
                TraceKind::Rebalance,
                format!(
                    "shard={} {:?}->{} epoch={}",
                    moved.shard,
                    moved.from.as_ref().map(|node| node.as_ref()),
                    moved.to,
                    moved.epoch.0
                ),
            );
        }
    }

    fn store_plan(&mut self, operation: Operation) -> (FaultPlan, Option<StoreFailureKind>) {
        let plan = FaultPlan::seeded(self.config.store_seed);
        if self.outage {
            return (
                plan.with_fail_next_for(operation, 1),
                Some(StoreFailureKind::Outage),
            );
        }
        if operation.is_write()
            && let Some(remaining) = self.lost.get_mut(&operation)
            && *remaining > 0
        {
            *remaining -= 1;
            return (
                plan.with_lost_response_next_for(operation, 1),
                Some(StoreFailureKind::LostResponse),
            );
        }
        (plan, None)
    }

    fn note_store_failure(
        &mut self,
        operation: Operation,
        expected: Option<StoreFailureKind>,
        error: &StoreError,
    ) -> StoreFailureKind {
        let kind = expected.unwrap_or(StoreFailureKind::Other);
        self.store_failures = self.store_failures.saturating_add(1);
        self.record_trace(
            TraceKind::StoreFault,
            format!("{operation:?} {kind:?}: {error}"),
        );
        if kind == StoreFailureKind::LostResponse {
            self.lost_responses = self.lost_responses.saturating_add(1);
            self.fault_log.push(FaultRecord {
                at_ms: self.now_ms(),
                kind: FaultKind::LostResponse {
                    operation,
                    count: 1,
                },
                detail: format!("write committed but response was lost: {error}"),
            });
        }
        kind
    }

    async fn store_put(
        &mut self,
        key: &str,
        data: Vec<u8>,
    ) -> std::result::Result<ObjectMeta, StoreFailure> {
        let (plan, expected) = self.store_plan(Operation::Put);
        let result = {
            let store = FaultyStore::new(&self.store, plan);
            store.put(key, data).await
        };
        match result {
            Ok(meta) => Ok(meta),
            Err(error) => {
                let kind = self.note_store_failure(Operation::Put, expected, &error);
                Err(StoreFailure {
                    kind,
                    message: error.to_string(),
                })
            }
        }
    }

    #[allow(dead_code)]
    async fn store_get(
        &mut self,
        key: &str,
    ) -> std::result::Result<Option<aggbalancer_core::Object>, StoreFailure> {
        let (plan, expected) = self.store_plan(Operation::Get);
        let result = {
            let store = FaultyStore::new(&self.store, plan);
            store.get(key).await
        };
        match result {
            Ok(object) => Ok(object),
            Err(error) => {
                let kind = self.note_store_failure(Operation::Get, expected, &error);
                Err(StoreFailure {
                    kind,
                    message: error.to_string(),
                })
            }
        }
    }

    #[allow(dead_code)]
    async fn store_put_if_absent(
        &mut self,
        key: &str,
        data: Vec<u8>,
    ) -> std::result::Result<PutOutcome, StoreFailure> {
        let (plan, expected) = self.store_plan(Operation::PutIfAbsent);
        let result = {
            let store = FaultyStore::new(&self.store, plan);
            store.put_if_absent(key, data).await
        };
        match result {
            Ok(outcome) => Ok(outcome),
            Err(error) => {
                let kind = self.note_store_failure(Operation::PutIfAbsent, expected, &error);
                Err(StoreFailure {
                    kind,
                    message: error.to_string(),
                })
            }
        }
    }

    #[allow(dead_code)]
    async fn store_put_if_match(
        &mut self,
        key: &str,
        data: Vec<u8>,
        etag: &str,
    ) -> std::result::Result<PutOutcome, StoreFailure> {
        let (plan, expected) = self.store_plan(Operation::PutIfMatch);
        let result = {
            let store = FaultyStore::new(&self.store, plan);
            store.put_if_match(key, data, etag).await
        };
        match result {
            Ok(outcome) => Ok(outcome),
            Err(error) => {
                let kind = self.note_store_failure(Operation::PutIfMatch, expected, &error);
                Err(StoreFailure {
                    kind,
                    message: error.to_string(),
                })
            }
        }
    }
}

fn encode_batch(batch: &ClientBatch) -> Vec<u8> {
    let mut out = format!(
        "batch={} client={} tenant={} stream={} ack={:?} events=",
        batch.id, batch.client, batch.tenant, batch.stream, batch.ack_mode
    )
    .into_bytes();
    for (index, event) in batch.events.iter().enumerate() {
        if index > 0 {
            out.push(b',');
        }
        out.extend_from_slice(event.id.to_string().as_bytes());
    }
    out
}

/// Returns the event ids in a batch. Useful to tests and dashboards.
pub fn batch_events(batch: &ClientBatch) -> Vec<EventId> {
    batch.event_ids().collect()
}

/// Returns the batch id type alias so callers do not need to import `event`.
pub type SimBatchId = BatchId;

/// Returns the node ids in a model, in deterministic order.
pub fn node_ids<M: ClusterModel>(model: &M) -> Vec<NodeId> {
    model
        .nodes()
        .iter()
        .map(|node: &Node| node.id.clone())
        .collect()
}

/// Returns the set of shard ids acknowledged by one node.
pub fn acknowledged_by<M: ClusterModel>(model: &M, node: &NodeId) -> BTreeSet<EventId> {
    model
        .node(node)
        .map(|node| node.acknowledged.clone())
        .unwrap_or_default()
}
