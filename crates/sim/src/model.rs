//! The model-level cluster implementation.
//!
//! This is deliberately behind [`ClusterModel`]. The simulator only knows how
//! to schedule events, drive the object store and ask the model to apply a
//! batch. [`crate::runtime::RuntimeCluster`] implements the same trait with
//! real shard acquire, recover, serve and hand-over operations.

use std::collections::{BTreeMap, BTreeSet};

use aggbalancer_core::{
    Epoch, FakeClock, Incarnation, Member, MemberState, NodeId, RingDocument, ShardId, StreamName,
    TenantId,
};
use aggbalancer_objstore::Operation;
use aggbalancer_placement::RendezvousPlacement;
use aggbalancer_plan::{AggregateSpec, CompiledPlan, Engine, Event, Expr, GroupKey, Plan, Value};
use xxhash_rust::xxh3::xxh3_64;

use crate::error::{Result, SimError};
use crate::event::{ClientBatch, EventId, WorkloadEvent};
use crate::invariant::{
    AckRecord, InvariantModel, RecoveryCheck, ReplayRecord, WriterAccept, WriterId,
};
use crate::node::{Node, NodeState};

/// Configuration for the model-level shard state and recovery.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelConfig {
    /// Tumbling window size used by the plan engine.
    pub window_ms: i64,
    /// Allowed event-time lateness.
    pub allowed_lateness_ms: i64,
    /// Snapshot a shard after this many new events. `0` disables count-based
    /// snapshots (used by the budget-violation test).
    pub snapshot_every: u64,
    /// Snapshot a changed shard after this much simulated time. `0` disables
    /// time-based snapshots.
    pub snapshot_interval_ms: u64,
}

impl Default for ModelConfig {
    fn default() -> Self {
        Self {
            window_ms: 60_000,
            allowed_lateness_ms: 0,
            snapshot_every: 128,
            snapshot_interval_ms: 60_000,
        }
    }
}

/// Who currently owns a shard, and at which ring epoch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnerInfo {
    pub node: NodeId,
    pub incarnation: Incarnation,
    pub epoch: Epoch,
}

impl OwnerInfo {
    pub fn writer(&self) -> WriterId {
        WriterId::new(self.node.clone(), self.incarnation)
    }
}

/// A shard whose owner changed while rebalancing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ShardMove {
    pub shard: ShardId,
    pub from: Option<NodeId>,
    pub to: NodeId,
    pub epoch: Epoch,
}

/// Result of applying one client batch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BatchOutcome {
    pub shard: ShardId,
    pub accepted: bool,
    pub rejected: bool,
    pub reason: Option<String>,
    pub unique_events: u64,
    pub duplicate_events: u64,
    pub newly_acked: u64,
}

/// Result of declaring a node dead.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeadOutcome {
    pub declared: bool,
    pub was_controller: bool,
    pub moves: Vec<ShardMove>,
}

/// How a woken node came back.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WakeKind {
    /// It had been declared dead and now has a new incarnation.
    Restarted,
    /// It was slow/crashed but had not been declared dead.
    Resumed,
    /// It was already alive.
    AlreadyAlive,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WakeOutcome {
    pub kind: WakeKind,
    pub moves: Vec<ShardMove>,
}

/// Extra counters reported by a cluster implementation.
///
/// The model-level cluster has no real recovery or store, so all of these are
/// zero. The real [`crate::runtime::RuntimeCluster`] fills them from the shard
/// runtime and the fault-injected store.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ModelCounters {
    /// Shards that completed a recovery (snapshot plus WAL tail).
    pub shards_recovered: u64,
    /// Shards whose owner changed.
    pub handovers: u64,
    /// Append attempts rejected by a manifest check (including zombie writes).
    pub fenced_appends: u64,
    /// WAL records replayed by all recoveries.
    pub replay_records: u64,
    /// Object-store operations that failed.
    pub store_failures: u64,
    /// Writes that committed but whose response was lost.
    pub lost_responses: u64,
}

/// The interface the simulator uses to drive a cluster.
///
/// The methods are intentionally coarse: the simulator decides *when* a fault
/// happens; the model decides what that means for shards, writers and recovery.
#[allow(async_fn_in_trait)]
pub trait ClusterModel: InvariantModel {
    fn nodes(&self) -> Vec<Node>;

    fn node(&self, id: &NodeId) -> Option<Node> {
        self.nodes().into_iter().find(|node| &node.id == id)
    }

    fn ring(&self) -> &RingDocument;

    fn controller(&self) -> Option<&NodeId>;

    fn set_controller(&mut self, controller: Option<NodeId>);

    fn take_controller(&mut self) -> Option<NodeId>;

    fn elect_controller(&mut self) -> Option<NodeId>;

    fn shard_count(&self) -> u32;

    fn owner_info(&self, shard: ShardId) -> Option<OwnerInfo>;

    async fn rebalance(&mut self, now_ms: u64) -> Result<Vec<ShardMove>>;

    async fn record_batch(
        &mut self,
        batch: &ClientBatch,
        owner: OwnerInfo,
        acked: bool,
        now_ms: u64,
    ) -> Result<BatchOutcome>;

    fn crash_node(&mut self, node: &NodeId, now_ms: u64) -> bool;

    fn slow_node(&mut self, node: &NodeId, now_ms: u64) -> bool;

    async fn declare_dead(&mut self, node: &NodeId, now_ms: u64) -> Result<DeadOutcome>;

    async fn wake_node(&mut self, node: &NodeId, now_ms: u64) -> Result<WakeOutcome>;

    fn duplicate_events(&self) -> u64;

    fn rejected_batches(&self) -> u64;

    fn total_late_dropped(&self) -> u64;

    fn state_event_count(&self) -> u64;

    /// Clock shared with the simulator when the model owns a runtime clock.
    ///
    /// The model-level cluster returns `None`; the simulator then creates its
    /// own [`FakeClock`]. The real shard runtime returns the clock its managers
    /// were built with so simulated time and lease staleness agree.
    fn model_clock(&self) -> Option<FakeClock> {
        None
    }

    /// True when the model implements its own durable write path.
    ///
    /// The simulator normally performs a WAL-shaped object-store write before
    /// calling [`ClusterModel::record_batch`]. The real runtime writes through
    /// `ShardManager::append`, so the simulator must not duplicate that write.
    fn handles_durability(&self) -> bool {
        false
    }

    /// Toggle the object-store write outage seen by the model.
    fn set_store_outage(&mut self, _outage: bool) {}

    /// Arm a lost-response fault for the model's store.
    fn arm_lost_response(&mut self, _operation: Operation, _count: u64) {}

    /// Called once after each event is delivered, before invariants are checked.
    async fn tick(&mut self, _now_ms: u64) -> Result<()> {
        Ok(())
    }

    /// Called when the event queue is exhausted (flush uploads, final fences).
    async fn finish(&mut self, now_ms: u64) -> Result<()> {
        self.tick(now_ms).await
    }

    fn model_counters(&self) -> ModelCounters {
        ModelCounters::default()
    }
}

#[derive(Clone, Debug)]
struct EventRecord {
    event: WorkloadEvent,
    tenant: TenantId,
    stream: StreamName,
    bytes: u64,
}

struct ShardData {
    log: BTreeMap<EventId, EventRecord>,
    order: Vec<EventId>,
    engine: Engine,
    snapshot: Option<Vec<u8>>,
    snapshot_log_len: usize,
    snapshot_log_bytes: u64,
    log_bytes: u64,
    last_snapshot_ms: u64,
}

impl ShardData {
    fn new(plan: &CompiledPlan) -> Self {
        Self {
            log: BTreeMap::new(),
            order: Vec::new(),
            engine: Engine::new(plan.clone()),
            snapshot: None,
            snapshot_log_len: 0,
            snapshot_log_bytes: 0,
            log_bytes: 0,
            last_snapshot_ms: 0,
        }
    }

    fn apply(&mut self, record: &EventRecord) -> Result<()> {
        apply_record(&mut self.engine, record)
    }

    fn maybe_snapshot(&mut self, now_ms: u64, every: u64, interval_ms: u64) {
        if self.order.len() == self.snapshot_log_len {
            return;
        }
        let new_events = (self.order.len() - self.snapshot_log_len) as u64;
        let count_due = every > 0 && new_events >= every;
        let time_due =
            interval_ms > 0 && now_ms.saturating_sub(self.last_snapshot_ms) >= interval_ms;
        if !count_due && !time_due {
            return;
        }
        self.snapshot = Some(self.engine.snapshot_state());
        self.snapshot_log_len = self.order.len();
        self.snapshot_log_bytes = self.log_bytes;
        self.last_snapshot_ms = now_ms;
    }
}

fn apply_record(engine: &mut Engine, record: &EventRecord) -> Result<()> {
    let mut row = aggbalancer_plan::Row::new();
    row.insert("tenant".to_owned(), Value::Str(record.tenant.0.clone()));
    row.insert("stream".to_owned(), Value::Str(record.stream.0.clone()));
    row.insert("value".to_owned(), Value::Int(record.event.value));
    engine.push(Event::new(record.event.time_ms, row))?;
    Ok(())
}

fn record_size(tenant: &TenantId, stream: &StreamName) -> u64 {
    // event id, event time and value plus the two variable-length fields.
    8 + 8 + 8 + tenant.0.len() as u64 + stream.0.len() as u64
}

/// Builds a deterministic aggregation plan for every shard.
pub(crate) fn build_plan(config: &ModelConfig) -> Result<CompiledPlan> {
    let plan = Plan::builder("events")
        .tumbling(config.window_ms)
        .aggregate(
            vec![
                GroupKey::new("tenant", Expr::column("tenant")),
                GroupKey::new("stream", Expr::column("stream")),
            ],
            vec![
                AggregateSpec::count_all("events"),
                AggregateSpec::sum("value", Expr::column("value")),
            ],
        )
        .sink("sim_counts")
        .allowed_lateness_ms(config.allowed_lateness_ms)
        .compile()?;
    Ok(plan)
}

/// Model-level cluster used by the simulator until #16 lands.
pub struct ModelCluster {
    nodes: Vec<Node>,
    ring: RingDocument,
    placement: RendezvousPlacement,
    assignment: Vec<NodeId>,
    controller: Option<NodeId>,
    shards: BTreeMap<ShardId, ShardData>,
    acks: Vec<AckRecord>,
    acked: BTreeSet<EventId>,
    state_events: BTreeSet<EventId>,
    writers: Vec<WriterAccept>,
    recoveries: Vec<RecoveryCheck>,
    replays: Vec<ReplayRecord>,
    duplicate_events: u64,
    rejected_batches: u64,
    next_accept_seq: u64,
    config: ModelConfig,
    plan: CompiledPlan,
}

impl ModelCluster {
    /// Creates a cluster with `node_count` active nodes and the given shard
    /// count. Placement is computed by the real `aggbalancer-placement` crate.
    pub fn new(node_count: usize, shard_count: u32, config: ModelConfig) -> Result<Self> {
        if node_count == 0 {
            return Err(SimError::Model(
                "a cluster needs at least one node".to_owned(),
            ));
        }
        let plan = build_plan(&config)?;
        let mut ring = RingDocument::new(shard_count);
        let mut nodes = Vec::with_capacity(node_count);
        for index in 0..node_count {
            let id = NodeId(format!("n{index}"));
            let incarnation = Incarnation(1);
            nodes.push(Node::new(id.clone(), incarnation));
            ring.members.push(Member {
                id,
                address: String::new(),
                weight: 1.0,
                state: MemberState::Active,
                incarnation,
            });
        }

        let placement = RendezvousPlacement::new();
        let assignment = placement.assign(&ring)?;
        let controller = nodes.first().map(|node| node.id.clone());
        let mut shards = BTreeMap::new();
        for shard in 0..shard_count {
            shards.insert(shard, ShardData::new(&plan));
        }

        let mut model = Self {
            nodes,
            ring,
            placement,
            assignment,
            controller,
            shards,
            acks: Vec::new(),
            acked: BTreeSet::new(),
            state_events: BTreeSet::new(),
            writers: Vec::new(),
            recoveries: Vec::new(),
            replays: Vec::new(),
            duplicate_events: 0,
            rejected_batches: 0,
            next_accept_seq: 0,
            config,
            plan,
        };
        model.sync_owned_shards();
        Ok(model)
    }

    pub fn config(&self) -> &ModelConfig {
        &self.config
    }

    pub fn assignment(&self) -> &[NodeId] {
        &self.assignment
    }

    pub fn accepted_events(&self) -> u64 {
        self.state_events.len() as u64
    }

    fn sync_owned_shards(&mut self) {
        for node in &mut self.nodes {
            node.owned_shards.clear();
        }
        for (shard, owner) in self.assignment.iter().enumerate() {
            if let Some(node) = self.nodes.iter_mut().find(|node| &node.id == owner) {
                node.owned_shards.insert(shard as ShardId);
            }
        }
    }

    fn compute_recovery(
        &self,
        shard: ShardId,
        epoch: Epoch,
        now_ms: u64,
    ) -> Result<Option<(RecoveryCheck, ReplayRecord)>> {
        let data = match self.shards.get(&shard) {
            Some(data) if !data.order.is_empty() => data,
            _ => return Ok(None),
        };

        let tail = &data.order[data.snapshot_log_len..];
        let recovered = rebuild_engine(&self.plan, data.snapshot.as_deref(), tail, &data.log)?;
        let clean = rebuild_engine(&self.plan, None, &data.order, &data.log)?;
        let recovered_hash = xxh3_64(&recovered.snapshot_state());
        let clean_replay_hash = xxh3_64(&clean.snapshot_state());
        let events = tail.len() as u64;
        let bytes = data.log_bytes.saturating_sub(data.snapshot_log_bytes);

        Ok(Some((
            RecoveryCheck {
                shard,
                epoch,
                recovered_hash,
                clean_replay_hash,
                events_replayed: events,
            },
            ReplayRecord {
                shard,
                epoch,
                at_ms: now_ms,
                events,
                bytes,
            },
        )))
    }
}

fn rebuild_engine(
    plan: &CompiledPlan,
    snapshot: Option<&[u8]>,
    order: &[EventId],
    log: &BTreeMap<EventId, EventRecord>,
) -> Result<Engine> {
    let mut engine = Engine::new(plan.clone());
    if let Some(snapshot) = snapshot {
        engine.restore_state(snapshot)?;
    }
    for id in order {
        let record = log
            .get(id)
            .ok_or_else(|| SimError::Model(format!("shard log is missing event {id}")))?;
        apply_record(&mut engine, record)?;
    }
    Ok(engine)
}

impl InvariantModel for ModelCluster {
    fn ack_records(&self) -> &[AckRecord] {
        &self.acks
    }

    fn contains_event(&self, event: EventId) -> bool {
        self.state_events.contains(&event)
    }

    fn writer_accepts(&self) -> &[WriterAccept] {
        &self.writers
    }

    fn recovery_checks(&self) -> &[RecoveryCheck] {
        &self.recoveries
    }

    fn replay_records(&self) -> &[ReplayRecord] {
        &self.replays
    }
}

impl ClusterModel for ModelCluster {
    fn nodes(&self) -> Vec<Node> {
        self.nodes.clone()
    }

    fn ring(&self) -> &RingDocument {
        &self.ring
    }

    fn controller(&self) -> Option<&NodeId> {
        self.controller.as_ref()
    }

    fn set_controller(&mut self, controller: Option<NodeId>) {
        self.controller = controller;
    }

    fn take_controller(&mut self) -> Option<NodeId> {
        self.controller.take()
    }

    fn elect_controller(&mut self) -> Option<NodeId> {
        let elected = self
            .nodes
            .iter()
            .filter(|node| node.state == NodeState::Alive)
            .map(|node| node.id.clone())
            .min();
        if elected.is_some() {
            self.controller = elected.clone();
        }
        elected
    }

    fn shard_count(&self) -> u32 {
        self.ring.shard_count
    }

    fn owner_info(&self, shard: ShardId) -> Option<OwnerInfo> {
        let node_id = self.assignment.get(shard as usize)?;
        let node = self.nodes.iter().find(|node| &node.id == node_id)?;
        if !node.state.accepts_writes() {
            return None;
        }
        Some(OwnerInfo {
            node: node.id.clone(),
            incarnation: node.incarnation,
            epoch: self.ring.version,
        })
    }

    async fn rebalance(&mut self, now_ms: u64) -> Result<Vec<ShardMove>> {
        let previous = self.assignment.clone();
        let next = self.placement.assign(&self.ring)?;
        if previous == next {
            self.sync_owned_shards();
            return Ok(Vec::new());
        }

        if !previous.is_empty() {
            self.ring.version = Epoch(self.ring.version.0.saturating_add(1));
        }
        let epoch = self.ring.version;
        let mut moves = Vec::new();
        for (index, to) in next.iter().enumerate() {
            let shard = index as ShardId;
            let from = previous.get(index).cloned();
            if from.as_ref() == Some(to) {
                continue;
            }
            if let Some((check, replay)) = self.compute_recovery(shard, epoch, now_ms)? {
                self.recoveries.push(check);
                self.replays.push(replay);
            }
            moves.push(ShardMove {
                shard,
                from,
                to: to.clone(),
                epoch,
            });
        }
        self.assignment = next;
        self.sync_owned_shards();
        Ok(moves)
    }

    async fn record_batch(
        &mut self,
        batch: &ClientBatch,
        owner: OwnerInfo,
        acked: bool,
        now_ms: u64,
    ) -> Result<BatchOutcome> {
        let shard = batch.shard(self.ring.shard_count);
        let current = self.owner_info(shard);
        let still_owner = current.as_ref().is_some_and(|current| {
            current.node == owner.node
                && current.incarnation == owner.incarnation
                && current.epoch == owner.epoch
        });
        if !still_owner {
            self.rejected_batches = self.rejected_batches.saturating_add(1);
            return Ok(BatchOutcome {
                shard,
                accepted: false,
                rejected: true,
                reason: Some("not the current owner or epoch".to_owned()),
                unique_events: 0,
                duplicate_events: 0,
                newly_acked: 0,
            });
        }

        let mut unique_ids = Vec::new();
        let mut unique = 0u64;
        let mut duplicate = 0u64;
        {
            let data = self
                .shards
                .get_mut(&shard)
                .ok_or_else(|| SimError::Model(format!("shard {shard} is not modeled")))?;
            for event in &batch.events {
                if data.log.contains_key(&event.id) {
                    duplicate = duplicate.saturating_add(1);
                    continue;
                }
                let record = EventRecord {
                    event: event.clone(),
                    tenant: batch.tenant.clone(),
                    stream: batch.stream.clone(),
                    bytes: record_size(&batch.tenant, &batch.stream),
                };
                data.apply(&record)?;
                let bytes = record.bytes;
                data.log.insert(event.id, record);
                data.order.push(event.id);
                data.log_bytes = data.log_bytes.saturating_add(bytes);
                unique_ids.push(event.id);
                unique = unique.saturating_add(1);
            }
            data.maybe_snapshot(
                now_ms,
                self.config.snapshot_every,
                self.config.snapshot_interval_ms,
            );
        }

        for id in &unique_ids {
            self.state_events.insert(*id);
        }
        if unique > 0 {
            let seq = self.next_accept_seq;
            self.next_accept_seq = self.next_accept_seq.saturating_add(1);
            self.writers.push(WriterAccept {
                shard,
                writer: owner.writer(),
                epoch: owner.epoch,
                seq,
                events: unique,
            });
        }

        let mut newly_acked = 0u64;
        if acked {
            for event in &batch.events {
                if self.acked.insert(event.id) {
                    self.acks.push(AckRecord {
                        event: event.id,
                        shard,
                        node: owner.node.clone(),
                        incarnation: owner.incarnation,
                        batch: batch.id,
                    });
                    newly_acked = newly_acked.saturating_add(1);
                }
                if let Some(node) = self.nodes.iter_mut().find(|node| node.id == owner.node) {
                    node.acknowledged.insert(event.id);
                }
            }
        }

        self.duplicate_events = self.duplicate_events.saturating_add(duplicate);
        Ok(BatchOutcome {
            shard,
            accepted: unique > 0 || duplicate > 0,
            rejected: false,
            reason: None,
            unique_events: unique,
            duplicate_events: duplicate,
            newly_acked,
        })
    }

    fn crash_node(&mut self, node: &NodeId, now_ms: u64) -> bool {
        let Some(node) = self
            .nodes
            .iter_mut()
            .find(|candidate| &candidate.id == node)
        else {
            return false;
        };
        if !matches!(node.state, NodeState::Alive | NodeState::Slow) {
            return false;
        }
        node.state = NodeState::Crashed;
        node.unhealthy_since_ms = Some(now_ms);
        true
    }

    fn slow_node(&mut self, node: &NodeId, now_ms: u64) -> bool {
        let Some(node) = self
            .nodes
            .iter_mut()
            .find(|candidate| &candidate.id == node)
        else {
            return false;
        };
        if !matches!(node.state, NodeState::Alive) {
            return false;
        }
        node.state = NodeState::Slow;
        node.unhealthy_since_ms = Some(now_ms);
        true
    }

    async fn declare_dead(&mut self, node: &NodeId, now_ms: u64) -> Result<DeadOutcome> {
        let Some(target) = self
            .nodes
            .iter_mut()
            .find(|candidate| &candidate.id == node)
        else {
            return Ok(DeadOutcome {
                declared: false,
                was_controller: false,
                moves: Vec::new(),
            });
        };
        if target.state == NodeState::Dead || !target.state.is_unhealthy() {
            return Ok(DeadOutcome {
                declared: false,
                was_controller: false,
                moves: Vec::new(),
            });
        }
        target.state = NodeState::Dead;
        target.unhealthy_since_ms = Some(now_ms);
        let id = target.id.clone();
        let was_controller = self.controller.as_ref() == Some(&id);
        if let Some(member) = self.ring.member_mut(&id) {
            member.state = MemberState::Dead;
        }
        if was_controller {
            self.controller = None;
        }
        let moves = self.rebalance(now_ms).await?;
        Ok(DeadOutcome {
            declared: true,
            was_controller,
            moves,
        })
    }

    async fn wake_node(&mut self, node: &NodeId, now_ms: u64) -> Result<WakeOutcome> {
        let Some(target) = self
            .nodes
            .iter_mut()
            .find(|candidate| &candidate.id == node)
        else {
            return Ok(WakeOutcome {
                kind: WakeKind::AlreadyAlive,
                moves: Vec::new(),
            });
        };
        match target.state {
            NodeState::Alive => Ok(WakeOutcome {
                kind: WakeKind::AlreadyAlive,
                moves: Vec::new(),
            }),
            NodeState::Slow | NodeState::Crashed => {
                target.state = NodeState::Alive;
                target.unhealthy_since_ms = None;
                Ok(WakeOutcome {
                    kind: WakeKind::Resumed,
                    moves: Vec::new(),
                })
            }
            NodeState::Dead => {
                target.incarnation = Incarnation(target.incarnation.0.saturating_add(1));
                target.state = NodeState::Alive;
                target.unhealthy_since_ms = None;
                let id = target.id.clone();
                let incarnation = target.incarnation;
                if let Some(member) = self.ring.member_mut(&id) {
                    member.state = MemberState::Active;
                    member.incarnation = incarnation;
                }
                let moves = self.rebalance(now_ms).await?;
                Ok(WakeOutcome {
                    kind: WakeKind::Restarted,
                    moves,
                })
            }
        }
    }

    fn duplicate_events(&self) -> u64 {
        self.duplicate_events
    }

    fn rejected_batches(&self) -> u64 {
        self.rejected_batches
    }

    fn total_late_dropped(&self) -> u64 {
        self.shards
            .values()
            .map(|data| data.engine.late_dropped())
            .sum()
    }

    fn state_event_count(&self) -> u64 {
        self.state_events.len() as u64
    }
}
