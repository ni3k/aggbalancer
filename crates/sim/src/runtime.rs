//! Real shard-runtime binding for the simulation harness.
//!
//! [`RuntimeCluster`] implements [`ClusterModel`] with one real
//! [`ShardManager`] per node. It shares:
//!
//! * one [`MemoryStore`] behind [`SimStore`], a cloneable, seeded fault wrapper
//!   with the same fail-before / lost-response semantics as
//!   [`aggbalancer_objstore::FaultyStore`];
//! * one [`FakeClock`] owned by the simulator;
//! * one `tempfile` root with a per-node, per-incarnation local WAL directory.
//!
//! Every ring change is applied to every *live* node with
//! `ShardManager::apply_ring`, which performs recover-before-claim. Client
//! batches are routed to the owner computed by the real placement crate and
//! appended with `ShardManager::append`. The event loop calls `tick` on every
//! live node after each event, driving uploads, snapshots and fence checks.
//!
//! The invariant records are populated from the runtime, not from a model
//! ledger: acknowledgements only exist after a successful `append`, writer
//! accepts carry the manifest epoch returned by the manager, and recovery
//! records come from `recovery_report` plus `engine_snapshot_state`.
//!
//! # Fault semantics
//!
//! * **Crash / declare dead**: the failed node stops ticking and appending; its
//!   manager is left untouched (a zombie). Live nodes apply the new ring and
//!   recover its shards.
//! * **Zombie wake**: a dead node restarts with a new incarnation and a fresh
//!   manager. The previous manager is retained so a stale write can be routed
//!   to it; the manifest fence must reject it.
//! * **Store outage**: the injected store fails *writes*; reads (fence checks
//!   and recovery metadata) still work. This is what makes upload-ack and
//!   fsync-ack observably different: `AckMode::Upload` fails the append,
//!   `AckMode::Fsync` keeps the batch in the local WAL and the uploader retries
//!   on a later tick.
//! * **Lost response**: the write commits and the caller sees an error. If this
//!   happens inside `append`, the node manager is rebuilt from the shared store
//!   and the committed events are promoted into the accepted ledger, so a
//!   client retry is deduplicated instead of appended twice.
//! * **Controller crash**: controller ownership is model-level. The ring and
//!   node membership are unchanged; another live node is elected.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex as StdMutex};

use aggbalancer_core::{
    Epoch, FakeClock, Incarnation, Member, MemberState, NodeId, Object, ObjectMeta, ObjectStore,
    PutOutcome, RingDocument, ShardId, StoreError,
};
use aggbalancer_ingest::IngestEvent;
use aggbalancer_objstore::{FaultPlan, FaultyStore, MemoryStore, Operation};
use aggbalancer_placement::RendezvousPlacement;
use aggbalancer_plan::{CompiledPlan, Engine};
use aggbalancer_shard::{
    RecoveryConfig, ShardError, ShardManager, ShardManagerConfig, ShardState, SnapshotPolicy,
};
use async_trait::async_trait;
use tempfile::TempDir;
use xxhash_rust::xxh3::xxh3_64;

use crate::error::{Result, SimError};
use crate::event::{ClientBatch, EventId, WorkloadEvent};
use crate::invariant::{
    AckRecord, InvariantModel, RecoveryCheck, ReplayRecord, WriterAccept, WriterId,
};
use crate::model::{
    BatchOutcome, ClusterModel, DeadOutcome, ModelConfig, ModelCounters, OwnerInfo, ShardMove,
    WakeKind, WakeOutcome, build_plan,
};
use crate::node::{Node, NodeState};
use crate::sim::SimConfig;

/// Configuration for [`RuntimeCluster`].
#[derive(Clone, Debug, PartialEq)]
pub struct RuntimeConfig {
    pub node_count: usize,
    pub shard_count: u32,
    /// Plan window, lateness and snapshot cadence.
    pub model: ModelConfig,
    /// Budget reported by the invariant checker (the runtime recovery itself is
    /// intentionally unbounded so an over-budget recovery can be *observed* and
    /// reported by invariant #4 instead of aborting the run).
    pub replay_budget: crate::invariant::ReplayBudget,
    pub store_seed: u64,
    pub base_wall_ms: u64,
}

impl Default for RuntimeConfig {
    fn default() -> Self {
        Self {
            node_count: 4,
            shard_count: 256,
            model: ModelConfig::default(),
            replay_budget: crate::invariant::ReplayBudget::default(),
            store_seed: 0,
            base_wall_ms: 1_700_000_000_000,
        }
    }
}

impl RuntimeConfig {
    pub fn from_sim_config(config: &SimConfig) -> Self {
        Self {
            node_count: config.node_count,
            shard_count: config.shard_count,
            model: config.model.clone(),
            replay_budget: config.replay_budget,
            store_seed: config.store_seed,
            base_wall_ms: config.base_wall_ms,
        }
    }

    fn snapshot_policy(&self) -> SnapshotPolicy {
        // The model-level config counts events; the real policy counts bytes.
        // Estimate a record at 96 bytes. Zero disables the trigger.
        let max_log_bytes = if self.model.snapshot_every == 0 {
            u64::MAX
        } else {
            self.model.snapshot_every.saturating_mul(96)
        };
        let max_interval_ms = if self.model.snapshot_interval_ms == 0 {
            u64::MAX
        } else {
            self.model.snapshot_interval_ms
        };
        SnapshotPolicy::new(max_log_bytes, max_interval_ms)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Injection {
    None,
    FailBefore,
    LostResponse,
}

#[derive(Debug, Default)]
struct FaultControl {
    outage: bool,
    fail_next: BTreeMap<Operation, u64>,
    lost_next: BTreeMap<Operation, u64>,
    store_failures: u64,
    lost_responses: u64,
    /// Writes that committed but reported an error.
    lost_committed: u64,
}

/// A cloneable [`MemoryStore`] wrapper that injects deterministic faults.
///
/// `aggbalancer_objstore::FaultyStore` borrows its inner store and owns a
/// per-instance fault state, so it cannot be passed to `ShardManager` (which
/// requires `Clone + 'static`). `SimStore` owns an `Arc<MemoryStore>` and a
/// shared fault state, then delegates each operation to a freshly configured
/// `FaultyStore`. The observable fault semantics are the same.
#[derive(Clone)]
pub struct SimStore {
    inner: MemoryStore,
    control: Arc<StdMutex<FaultControl>>,
    seed: u64,
}

impl SimStore {
    pub fn new(seed: u64) -> Self {
        Self {
            inner: MemoryStore::new(),
            control: Arc::new(StdMutex::new(FaultControl::default())),
            seed,
        }
    }

    /// The backing store, for tests that want to inspect raw objects.
    pub fn inner(&self) -> &MemoryStore {
        &self.inner
    }

    fn control(&self) -> std::sync::MutexGuard<'_, FaultControl> {
        self.control
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn set_outage(&self, outage: bool) {
        self.control().outage = outage;
    }

    pub fn outage(&self) -> bool {
        self.control().outage
    }

    pub fn arm_failure(&self, operation: Operation, count: u64) {
        let mut control = self.control();
        let entry = control.fail_next.entry(operation).or_insert(0);
        *entry = entry.saturating_add(count);
    }

    pub fn arm_lost_response(&self, operation: Operation, count: u64) {
        let mut control = self.control();
        let entry = control.lost_next.entry(operation).or_insert(0);
        *entry = entry.saturating_add(count);
    }

    pub fn store_failures(&self) -> u64 {
        self.control().store_failures
    }

    pub fn lost_responses(&self) -> u64 {
        self.control().lost_responses
    }

    pub fn lost_committed(&self) -> u64 {
        self.control().lost_committed
    }

    fn plan_for(&self, operation: Operation) -> (FaultPlan, Injection) {
        let mut control = self.control();
        let plan = FaultPlan::seeded(self.seed);
        // A write outage models the object store refusing uploads while
        // coordination reads (fence checks, manifest reads) still work.
        if control.outage && operation.is_write() {
            return (plan.with_fail_next_for(operation, 1), Injection::FailBefore);
        }
        if let Some(remaining) = control.lost_next.get_mut(&operation)
            && *remaining > 0
        {
            *remaining -= 1;
            return (
                plan.with_lost_response_next_for(operation, 1),
                Injection::LostResponse,
            );
        }
        if let Some(remaining) = control.fail_next.get_mut(&operation)
            && *remaining > 0
        {
            *remaining -= 1;
            return (plan.with_fail_next_for(operation, 1), Injection::FailBefore);
        }
        (plan, Injection::None)
    }

    fn after(&self, operation: Operation, injection: Injection, failed: bool) {
        if !failed {
            return;
        }
        let mut control = self.control();
        control.store_failures = control.store_failures.saturating_add(1);
        match injection {
            Injection::LostResponse => {
                control.lost_responses = control.lost_responses.saturating_add(1);
                control.lost_committed = control.lost_committed.saturating_add(1);
            }
            Injection::FailBefore | Injection::None => {
                let _ = operation;
            }
        }
    }
}

#[async_trait]
impl ObjectStore for SimStore {
    async fn get(&self, key: &str) -> std::result::Result<Option<Object>, StoreError> {
        let (plan, injection) = self.plan_for(Operation::Get);
        let result = FaultyStore::new(&self.inner, plan).get(key).await;
        self.after(Operation::Get, injection, result.is_err());
        result
    }

    async fn get_range(
        &self,
        key: &str,
        start: u64,
        end: u64,
    ) -> std::result::Result<Option<Vec<u8>>, StoreError> {
        let (plan, injection) = self.plan_for(Operation::GetRange);
        let result = FaultyStore::new(&self.inner, plan)
            .get_range(key, start, end)
            .await;
        self.after(Operation::GetRange, injection, result.is_err());
        result
    }

    async fn put_if_absent(
        &self,
        key: &str,
        data: Vec<u8>,
    ) -> std::result::Result<PutOutcome, StoreError> {
        let (plan, injection) = self.plan_for(Operation::PutIfAbsent);
        let result = FaultyStore::new(&self.inner, plan)
            .put_if_absent(key, data)
            .await;
        self.after(Operation::PutIfAbsent, injection, result.is_err());
        result
    }

    async fn put_if_match(
        &self,
        key: &str,
        data: Vec<u8>,
        etag: &str,
    ) -> std::result::Result<PutOutcome, StoreError> {
        let (plan, injection) = self.plan_for(Operation::PutIfMatch);
        let result = FaultyStore::new(&self.inner, plan)
            .put_if_match(key, data, etag)
            .await;
        self.after(Operation::PutIfMatch, injection, result.is_err());
        result
    }

    async fn put(&self, key: &str, data: Vec<u8>) -> std::result::Result<ObjectMeta, StoreError> {
        let (plan, injection) = self.plan_for(Operation::Put);
        let result = FaultyStore::new(&self.inner, plan).put(key, data).await;
        self.after(Operation::Put, injection, result.is_err());
        result
    }

    async fn list(&self, prefix: &str) -> std::result::Result<Vec<ObjectMeta>, StoreError> {
        let (plan, injection) = self.plan_for(Operation::List);
        let result = FaultyStore::new(&self.inner, plan).list(prefix).await;
        self.after(Operation::List, injection, result.is_err());
        result
    }

    async fn delete(&self, key: &str) -> std::result::Result<(), StoreError> {
        let (plan, injection) = self.plan_for(Operation::Delete);
        let result = FaultyStore::new(&self.inner, plan).delete(key).await;
        self.after(Operation::Delete, injection, result.is_err());
        result
    }
}

struct RuntimeNode {
    node: Node,
    manager: Option<ShardManager<SimStore>>,
    /// Managers from previous incarnations, kept so a zombie write can try to
    /// append through the old fence.
    retired: Vec<ShardManager<SimStore>>,
    needs_rebuild: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Observation {
    expected_hash: u64,
    actual_hash: Option<u64>,
    ok: bool,
}

/// A cluster of real [`ShardManager`] instances sharing one object store,
/// clock and placement.
pub struct RuntimeCluster {
    nodes: Vec<RuntimeNode>,
    ring: RingDocument,
    placement: RendezvousPlacement,
    assignment: Vec<NodeId>,
    controller: Option<NodeId>,
    plan: CompiledPlan,
    clock: FakeClock,
    store: SimStore,
    wal_root: TempDir,
    generation: u64,
    clean: BTreeMap<ShardId, Engine>,
    accepted: BTreeSet<EventId>,
    event_shard: BTreeMap<EventId, ShardId>,
    acks: Vec<AckRecord>,
    acked: BTreeSet<EventId>,
    writers: Vec<WriterAccept>,
    recoveries: Vec<RecoveryCheck>,
    replays: Vec<ReplayRecord>,
    observations: BTreeMap<ShardId, Observation>,
    duplicate_events: u64,
    rejected_batches: u64,
    next_accept_seq: u64,
    counters: ModelCounters,
    config: RuntimeConfig,
}

impl RuntimeCluster {
    /// Builds `node_count` real shard managers over one shared store.
    pub async fn new(config: RuntimeConfig) -> Result<Self> {
        if config.node_count == 0 {
            return Err(SimError::Model(
                "a cluster needs at least one node".to_owned(),
            ));
        }
        if config.shard_count == 0 {
            return Err(SimError::Model(
                "a cluster needs at least one shard".to_owned(),
            ));
        }

        let plan = build_plan(&config.model)?;
        let mut ring = RingDocument::new(config.shard_count);
        let mut nodes = Vec::with_capacity(config.node_count);
        for index in 0..config.node_count {
            let id = NodeId(format!("n{index}"));
            let incarnation = Incarnation(1);
            nodes.push(RuntimeNode {
                node: Node::new(id.clone(), incarnation),
                manager: None,
                retired: Vec::new(),
                needs_rebuild: false,
            });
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
        let controller = nodes.first().map(|node| node.node.id.clone());
        let clock = FakeClock::new(config.base_wall_ms);
        let store = SimStore::new(config.store_seed);

        let mut cluster = Self {
            nodes,
            ring,
            placement,
            assignment,
            controller,
            plan,
            clock,
            store,
            wal_root: tempfile::tempdir()
                .map_err(|error| SimError::Model(format!("tempdir: {error}")))?,
            generation: 0,
            clean: BTreeMap::new(),
            accepted: BTreeSet::new(),
            event_shard: BTreeMap::new(),
            acks: Vec::new(),
            acked: BTreeSet::new(),
            writers: Vec::new(),
            recoveries: Vec::new(),
            replays: Vec::new(),
            observations: BTreeMap::new(),
            duplicate_events: 0,
            rejected_batches: 0,
            next_accept_seq: 0,
            counters: ModelCounters::default(),
            config,
        };

        for index in 0..cluster.nodes.len() {
            let incarnation = cluster.nodes[index].node.incarnation;
            let manager = cluster.build_manager(index, incarnation)?;
            cluster.nodes[index].manager = Some(manager);
        }
        cluster.apply_initial_ring().await?;
        cluster.sync_owned_shards();
        Ok(cluster)
    }

    pub async fn from_sim_config(config: &SimConfig) -> Result<Self> {
        Self::new(RuntimeConfig::from_sim_config(config)).await
    }

    pub fn config(&self) -> &RuntimeConfig {
        &self.config
    }

    pub fn store(&self) -> &SimStore {
        &self.store
    }

    /// The manager currently serving `node`, if any.
    pub fn manager(&self, node: &NodeId) -> Option<&ShardManager<SimStore>> {
        self.nodes
            .iter()
            .find(|candidate| &candidate.node.id == node)
            .and_then(|candidate| candidate.manager.as_ref())
    }

    /// Number of distinct events accepted by the real shard runtime.
    pub fn accepted_events(&self) -> u64 {
        self.accepted.len() as u64
    }

    fn node_index(&self, id: &NodeId) -> Option<usize> {
        self.nodes
            .iter()
            .position(|candidate| &candidate.node.id == id)
    }

    fn build_manager(
        &mut self,
        index: usize,
        incarnation: Incarnation,
    ) -> Result<ShardManager<SimStore>> {
        let node_id = self.nodes[index].node.id.clone();
        self.generation = self.generation.saturating_add(1);
        let directory = self.wal_root.path().join(format!(
            "{}-{}-{}",
            node_id.as_ref(),
            incarnation.0,
            self.generation
        ));
        let mut manager_config = ShardManagerConfig::new(directory);
        manager_config.snapshot_policy = self.config.snapshot_policy();
        // The simulator budget is enforced by invariant #4. Keep the runtime
        // recovery unbounded so an over-budget takeover is observable instead
        // of failing with a hard error and leaving no report to check.
        manager_config.recovery_config = RecoveryConfig::new(u64::MAX, u64::MAX);
        manager_config.stale_after_ms = 1;
        // A tick follows every event; flushing on every tick keeps fsync-acked
        // records from lingering in the uploader buffer.
        manager_config.uploader_config.flush_interval_ms = 0;
        ShardManager::from_compiled_plan(
            self.store.clone(),
            Arc::new(self.clock.clone()),
            node_id,
            incarnation,
            self.plan.clone(),
            manager_config,
        )
        .map_err(SimError::from)
    }

    async fn apply_initial_ring(&mut self) -> Result<()> {
        let ring = self.ring.clone();
        for node in &self.nodes {
            if let Some(manager) = &node.manager {
                manager.apply_ring(&ring).await.map_err(SimError::from)?;
            }
        }
        Ok(())
    }

    fn sync_owned_shards(&mut self) {
        for node in &mut self.nodes {
            node.node.owned_shards.clear();
        }
        for (shard, owner) in self.assignment.iter().enumerate() {
            if let Some(node) = self
                .nodes
                .iter_mut()
                .find(|candidate| &candidate.node.id == owner)
            {
                node.node.owned_shards.insert(shard as ShardId);
            }
        }
    }

    fn drop_manager(&mut self, index: usize) {
        // Dropping the manager drops its uploader buffer. The caller only does
        // this for a failed append, whose records must not be uploaded later:
        // the client was not acknowledged and will retry.
        self.nodes[index].manager = None;
        self.nodes[index].needs_rebuild = true;
    }

    async fn rebuild_node(&mut self, index: usize) -> Result<()> {
        // A rebuild is a local process restart: a failed append may have left
        // records in the old WAL/uploader sequence, so the new manager uses a
        // fresh incarnation and therefore a fresh `wal/<node>/<incarnation>/`
        // prefix. Recovery reads the previous incarnation's objects and
        // replays any write that committed before the error.
        let incarnation = Incarnation(self.nodes[index].node.incarnation.0.saturating_add(1));
        self.nodes[index].node.incarnation = incarnation;
        let id = self.nodes[index].node.id.clone();
        if let Some(member) = self.ring.member_mut(&id) {
            member.incarnation = incarnation;
        }
        let manager = self.build_manager(index, incarnation)?;
        let ring = self.ring.clone();
        manager.apply_ring(&ring).await.map_err(SimError::from)?;
        self.nodes[index].manager = Some(manager);
        self.nodes[index].needs_rebuild = false;
        Ok(())
    }

    async fn rebuild_if_needed(&mut self, index: usize) -> Result<()> {
        if self.nodes[index].manager.is_none() && !self.store.outage() {
            self.rebuild_node(index).await?;
        }
        Ok(())
    }

    fn clean_engine(&mut self, shard: ShardId) -> &mut Engine {
        self.clean
            .entry(shard)
            .or_insert_with(|| Engine::new(self.plan.clone()))
    }

    fn expected_state(&self, shard: ShardId) -> Vec<u8> {
        match self.clean.get(&shard) {
            Some(engine) => engine.snapshot_state(),
            None => Engine::new(self.plan.clone()).snapshot_state(),
        }
    }

    async fn observe_shard(&mut self, shard: ShardId) {
        let expected = self.expected_state(shard);
        let owner = self.assignment.get(shard as usize).cloned();
        let actual = if let Some(owner) = owner
            && let Some(index) = self.node_index(&owner)
            && self.nodes[index].node.state.accepts_writes()
            && let Some(manager) = &self.nodes[index].manager
        {
            manager.engine_snapshot_state(shard).await
        } else {
            None
        };
        let ok = actual.as_deref() == Some(expected.as_slice());
        self.observations.insert(
            shard,
            Observation {
                expected_hash: xxh3_64(&expected),
                actual_hash: actual.as_deref().map(xxh3_64),
                ok,
            },
        );
    }

    async fn observe_owned_shards(&mut self, index: usize) {
        let shards: Vec<ShardId> = self.nodes[index]
            .node
            .owned_shards
            .iter()
            .copied()
            .collect();
        for shard in shards {
            self.observe_shard(shard).await;
        }
    }

    /// Recomputes the runtime-vs-ledger observation for every shard.
    ///
    /// Exposed so a test can corrupt real shard state and then prove that the
    /// invariant checker notices; normal runs update observations as part of
    /// append and recovery.
    pub async fn refresh_observations(&mut self) {
        let shards: Vec<ShardId> = self.clean.keys().copied().collect();
        for shard in shards {
            self.observe_shard(shard).await;
        }
    }

    async fn check_recovery(&mut self, shard: ShardId, epoch: Epoch, now_ms: u64) -> Result<()> {
        let owner = match self.assignment.get(shard as usize).cloned() {
            Some(owner) => owner,
            None => return Ok(()),
        };
        let Some(index) = self.node_index(&owner) else {
            return Ok(());
        };
        let Some(manager) = &self.nodes[index].manager else {
            return Ok(());
        };
        let recovery = manager.recovery_report(shard).await;
        let actual = manager.engine_snapshot_state(shard).await;
        let (Some(recovery), Some(actual)) = (recovery, actual) else {
            return Ok(());
        };
        let expected = self.expected_state(shard);
        self.recoveries.push(RecoveryCheck {
            shard,
            epoch,
            recovered_hash: xxh3_64(&actual),
            clean_replay_hash: xxh3_64(&expected),
            events_replayed: recovery.records_replayed,
        });
        self.replays.push(ReplayRecord {
            shard,
            epoch,
            at_ms: now_ms,
            events: recovery.records_replayed,
            bytes: recovery.bytes_read,
        });
        self.counters.shards_recovered = self.counters.shards_recovered.saturating_add(1);
        self.counters.replay_records = self
            .counters
            .replay_records
            .saturating_add(recovery.records_replayed);
        Ok(())
    }

    /// Records a fresh recovery comparison from the current runtime state.
    ///
    /// This is public for tests that deliberately corrupt a recovered engine
    /// and want to prove invariant #3 is non-vacuous.
    pub async fn recheck_recovery(&mut self, shard: ShardId, epoch: Epoch) -> Result<()> {
        self.check_recovery(shard, epoch, 0).await
    }

    async fn record_recoveries(&mut self, moves: &[ShardMove], now_ms: u64) -> Result<()> {
        for moved in moves {
            let epoch = moved.epoch;
            self.check_recovery(moved.shard, epoch, now_ms).await?;
            self.observe_shard(moved.shard).await;
        }
        Ok(())
    }

    fn ingest_event(&self, batch: &ClientBatch, event: &WorkloadEvent) -> IngestEvent {
        let payload = serde_json::json!({
            "id": event.id.to_string(),
            "tenant": batch.tenant.0,
            "stream": batch.stream.0,
            "value": event.value,
            "ts": event.time_ms,
        });
        IngestEvent::new(
            event.time_ms,
            Some(event.id.to_string()),
            serde_json::to_vec(&payload).unwrap_or_default(),
        )
    }

    fn accept_event(
        &mut self,
        shard: ShardId,
        batch: &ClientBatch,
        event: &WorkloadEvent,
    ) -> Result<()> {
        if !self.accepted.insert(event.id) {
            return Ok(());
        }
        let ingest = self.ingest_event(batch, event);
        let plan_event = ingest.to_plan_event().map_err(SimError::from)?;
        self.clean_engine(shard)
            .push(plan_event)
            .map_err(SimError::from)?;
        self.event_shard.insert(event.id, shard);
        Ok(())
    }

    fn note_writer(&mut self, shard: ShardId, owner: &OwnerInfo, epoch: Epoch, events: u64) {
        let seq = self.next_accept_seq;
        self.next_accept_seq = self.next_accept_seq.saturating_add(1);
        self.writers.push(WriterAccept {
            shard,
            writer: WriterId::new(owner.node.clone(), owner.incarnation),
            epoch,
            seq,
            events,
        });
    }

    async fn manifest_epoch(&self, shard: ShardId) -> Option<Epoch> {
        let owner = self.assignment.get(shard as usize)?;
        let node = self.nodes.iter().find(|node| &node.node.id == owner)?;
        let manager = node.manager.as_ref()?;
        manager
            .status(shard)
            .await
            .and_then(|status| status.epoch)
            .map(Epoch)
    }

    async fn append_error_recovery(
        &mut self,
        index: usize,
        shard: ShardId,
        batch: &ClientBatch,
        new_events: &[WorkloadEvent],
        lost_committed: bool,
        now_ms: u64,
    ) -> Result<()> {
        self.drop_manager(index);
        if lost_committed {
            // The WAL object committed before the error. Promote the events
            // now; a successful rebuild will replay them into the engine.
            for event in new_events {
                self.accept_event(shard, batch, event)?;
            }
        }
        if self.store.outage() {
            return Ok(());
        }
        self.rebuild_node(index).await?;
        self.observe_owned_shards(index).await;
        if lost_committed {
            let epoch = self.ring.version;
            self.check_recovery(shard, epoch, now_ms).await?;
            self.observe_shard(shard).await;
        }
        Ok(())
    }

    async fn reject_stale(
        &mut self,
        batch: &ClientBatch,
        owner: &OwnerInfo,
        shard: ShardId,
    ) -> Result<BatchOutcome> {
        let Some(index) = self.node_index(&owner.node) else {
            self.rejected_batches = self.rejected_batches.saturating_add(1);
            return Ok(rejected(shard, "unknown writer node"));
        };
        let retired = self.nodes[index]
            .retired
            .iter()
            .position(|manager| manager.incarnation() == owner.incarnation);
        let Some(retired_index) = retired else {
            self.rejected_batches = self.rejected_batches.saturating_add(1);
            return Ok(rejected(shard, "no manager for stale incarnation"));
        };
        let events: Vec<IngestEvent> = batch
            .events
            .iter()
            .map(|event| self.ingest_event(batch, event))
            .collect();
        let result = {
            let manager = &self.nodes[index].retired[retired_index];
            manager
                .append(&batch.tenant, &batch.stream, shard, &events, batch.ack_mode)
                .await
        };
        match result {
            Err(error) if error.is_fenced() => {
                self.counters.fenced_appends = self.counters.fenced_appends.saturating_add(1);
                self.rejected_batches = self.rejected_batches.saturating_add(1);
                Ok(rejected(shard, "stale writer fenced"))
            }
            Err(_) => {
                self.rejected_batches = self.rejected_batches.saturating_add(1);
                Ok(rejected(shard, "stale writer rejected"))
            }
            Ok(_) => {
                // This must be impossible with a working manifest fence. Record
                // a writer accept in the *current* epoch so invariant #2 turns
                // the safety violation into a test failure instead of hiding it.
                let epoch = match self.manifest_epoch(shard).await {
                    Some(epoch) => epoch,
                    None => self
                        .owner_info(shard)
                        .map(|owner| owner.epoch)
                        .unwrap_or(owner.epoch),
                };
                self.note_writer(shard, owner, epoch, batch.events.len() as u64);
                if let Some(current) = self.owner_info(shard) {
                    self.note_writer(shard, &current, current.epoch, 0);
                }
                self.rejected_batches = self.rejected_batches.saturating_add(1);
                Ok(rejected(shard, "stale writer unexpectedly accepted"))
            }
        }
    }
}

fn rejected(shard: ShardId, reason: &str) -> BatchOutcome {
    BatchOutcome {
        shard,
        accepted: false,
        rejected: true,
        reason: Some(reason.to_owned()),
        unique_events: 0,
        duplicate_events: 0,
        newly_acked: 0,
    }
}

impl InvariantModel for RuntimeCluster {
    fn ack_records(&self) -> &[AckRecord] {
        &self.acks
    }

    fn contains_event(&self, event: EventId) -> bool {
        let Some(shard) = self.event_shard.get(&event) else {
            return false;
        };
        self.accepted.contains(&event)
            && self
                .observations
                .get(shard)
                .is_some_and(|observation| observation.ok)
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

#[allow(async_fn_in_trait)]
impl ClusterModel for RuntimeCluster {
    fn nodes(&self) -> Vec<Node> {
        self.nodes.iter().map(|node| node.node.clone()).collect()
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
            .filter(|node| node.node.state == NodeState::Alive)
            .map(|node| node.node.id.clone())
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
        let node = self.nodes.iter().find(|node| &node.node.id == node_id)?;
        if !node.node.state.accepts_writes() {
            return None;
        }
        let manager = node.manager.as_ref()?;
        if manager.shard_state(shard) != Some(ShardState::Serving) {
            return None;
        }
        Some(OwnerInfo {
            node: node.node.id.clone(),
            incarnation: node.node.incarnation,
            epoch: self.ring.version,
        })
    }

    async fn rebalance(&mut self, now_ms: u64) -> Result<Vec<ShardMove>> {
        let previous = self.assignment.clone();
        let next = self.placement.assign(&self.ring)?;
        if previous == next {
            self.sync_owned_shards();
            for index in 0..self.nodes.len() {
                if self.nodes[index].node.state == NodeState::Alive {
                    self.rebuild_if_needed(index).await?;
                }
            }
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
            moves.push(ShardMove {
                shard,
                from,
                to: to.clone(),
                epoch,
            });
        }
        self.assignment = next;
        self.sync_owned_shards();
        self.counters.handovers = self.counters.handovers.saturating_add(moves.len() as u64);

        // Apply the ring to every live node. Former owners are drained first so
        // a planned handover flushes and snapshots before the new owner claims.
        let mut order: Vec<usize> = (0..self.nodes.len())
            .filter(|index| self.nodes[*index].node.state == NodeState::Alive)
            .collect();
        let former: BTreeSet<NodeId> = moves
            .iter()
            .filter_map(|moved| moved.from.clone())
            .collect();
        order.sort_by_key(|index| {
            let is_former = former.contains(&self.nodes[*index].node.id);
            (!is_former, *index)
        });

        let ring = self.ring.clone();
        for index in order {
            if self.nodes[index].manager.is_none() {
                self.rebuild_if_needed(index).await?;
            }
            if let Some(manager) = &self.nodes[index].manager {
                match manager.apply_ring(&ring).await {
                    Ok(()) => {}
                    // A former owner that lost a race with a new owner may be
                    // fenced. The shard has already moved; do not abort the
                    // whole rebalance.
                    Err(error) if error.is_fenced() => {
                        self.counters.fenced_appends =
                            self.counters.fenced_appends.saturating_add(1);
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        }

        if !previous.is_empty() {
            self.record_recoveries(&moves, now_ms).await?;
        }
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
            return self.reject_stale(batch, &owner, shard).await;
        }

        let mut seen = BTreeSet::new();
        let mut new_events = Vec::new();
        let mut duplicate = 0u64;
        for event in &batch.events {
            if !seen.insert(event.id) || self.accepted.contains(&event.id) {
                duplicate = duplicate.saturating_add(1);
            } else {
                new_events.push(event.clone());
            }
        }
        self.duplicate_events = self.duplicate_events.saturating_add(duplicate);

        let index = self
            .node_index(&owner.node)
            .ok_or_else(|| SimError::Model(format!("unknown node {}", owner.node)))?;

        let mut accepted_new = 0u64;
        if !new_events.is_empty() {
            let events: Vec<IngestEvent> = new_events
                .iter()
                .map(|event| self.ingest_event(batch, event))
                .collect();
            let before_lost = self.store.lost_committed();
            let append_epoch = {
                let manager = self.nodes[index]
                    .manager
                    .as_ref()
                    .ok_or_else(|| SimError::Model("node manager is rebuilding".to_owned()))?;
                manager
                    .status(shard)
                    .await
                    .and_then(|status| status.epoch)
                    .map(Epoch)
                    .unwrap_or(owner.epoch)
            };
            let result = {
                let manager = self.nodes[index].manager.as_ref().expect("checked");
                manager
                    .append(&batch.tenant, &batch.stream, shard, &events, batch.ack_mode)
                    .await
            };
            match result {
                Ok(append_ack) => {
                    accepted_new = append_ack.accepted.max(new_events.len() as u64);
                    for event in &new_events {
                        self.accept_event(shard, batch, event)?;
                    }
                    self.note_writer(shard, &owner, append_epoch, accepted_new);
                    self.observe_shard(shard).await;
                }
                Err(error) if error.is_fenced() => {
                    self.counters.fenced_appends = self.counters.fenced_appends.saturating_add(1);
                    self.rejected_batches = self.rejected_batches.saturating_add(1);
                    return Ok(rejected(shard, "append fenced"));
                }
                Err(error) if is_retryable_store_error(&error) => {
                    let lost_committed = self.store.lost_committed() > before_lost;
                    self.append_error_recovery(
                        index,
                        shard,
                        batch,
                        &new_events,
                        lost_committed,
                        now_ms,
                    )
                    .await?;
                    if lost_committed {
                        accepted_new = new_events.len() as u64;
                        // The writer was valid at the time of the append. Record
                        // it under the epoch it held *before* the rebuild claimed
                        // the shard for a new incarnation.
                        self.note_writer(shard, &owner, append_epoch, accepted_new);
                    } else {
                        self.rejected_batches = self.rejected_batches.saturating_add(1);
                        return Ok(rejected(shard, "append failed before commit"));
                    }
                }
                Err(_) => {
                    self.rejected_batches = self.rejected_batches.saturating_add(1);
                    return Ok(rejected(shard, "append failed"));
                }
            }
        }

        let observed = self
            .observations
            .get(&shard)
            .is_some_and(|observation| observation.ok);
        let mut newly_acked = 0u64;
        if acked && observed {
            for event in &batch.events {
                if self.acked.insert(event.id) {
                    self.acks.push(AckRecord {
                        event: event.id,
                        shard,
                        node: owner.node.clone(),
                        incarnation: owner.incarnation,
                        batch: batch.id,
                    });
                    if let Some(node) = self
                        .nodes
                        .iter_mut()
                        .find(|node| node.node.id == owner.node)
                    {
                        node.node.acknowledged.insert(event.id);
                    }
                    newly_acked = newly_acked.saturating_add(1);
                }
            }
        }

        Ok(BatchOutcome {
            shard,
            accepted: accepted_new > 0 || duplicate > 0,
            rejected: false,
            reason: None,
            unique_events: accepted_new,
            duplicate_events: duplicate,
            newly_acked,
        })
    }

    fn crash_node(&mut self, node: &NodeId, now_ms: u64) -> bool {
        let Some(index) = self.node_index(node) else {
            return false;
        };
        if !matches!(
            self.nodes[index].node.state,
            NodeState::Alive | NodeState::Slow
        ) {
            return false;
        }
        self.nodes[index].node.state = NodeState::Crashed;
        self.nodes[index].node.unhealthy_since_ms = Some(now_ms);
        true
    }

    fn slow_node(&mut self, node: &NodeId, now_ms: u64) -> bool {
        let Some(index) = self.node_index(node) else {
            return false;
        };
        if self.nodes[index].node.state != NodeState::Alive {
            return false;
        }
        self.nodes[index].node.state = NodeState::Slow;
        self.nodes[index].node.unhealthy_since_ms = Some(now_ms);
        true
    }

    async fn declare_dead(&mut self, node: &NodeId, now_ms: u64) -> Result<DeadOutcome> {
        let Some(index) = self.node_index(node) else {
            return Ok(DeadOutcome {
                declared: false,
                was_controller: false,
                moves: Vec::new(),
            });
        };
        if self.nodes[index].node.state == NodeState::Dead
            || !self.nodes[index].node.state.is_unhealthy()
        {
            return Ok(DeadOutcome {
                declared: false,
                was_controller: false,
                moves: Vec::new(),
            });
        }
        self.nodes[index].node.state = NodeState::Dead;
        self.nodes[index].node.unhealthy_since_ms = Some(now_ms);
        let id = self.nodes[index].node.id.clone();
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
        let Some(index) = self.node_index(node) else {
            return Ok(WakeOutcome {
                kind: WakeKind::AlreadyAlive,
                moves: Vec::new(),
            });
        };
        match self.nodes[index].node.state {
            NodeState::Alive => Ok(WakeOutcome {
                kind: WakeKind::AlreadyAlive,
                moves: Vec::new(),
            }),
            NodeState::Slow | NodeState::Crashed => {
                self.nodes[index].node.state = NodeState::Alive;
                self.nodes[index].node.unhealthy_since_ms = None;
                self.rebuild_if_needed(index).await?;
                Ok(WakeOutcome {
                    kind: WakeKind::Resumed,
                    moves: Vec::new(),
                })
            }
            NodeState::Dead => {
                if let Some(manager) = self.nodes[index].manager.take() {
                    self.nodes[index].retired.push(manager);
                }
                let incarnation =
                    Incarnation(self.nodes[index].node.incarnation.0.saturating_add(1));
                self.nodes[index].node.incarnation = incarnation;
                self.nodes[index].node.state = NodeState::Alive;
                self.nodes[index].node.unhealthy_since_ms = None;
                let id = self.nodes[index].node.id.clone();
                if let Some(member) = self.ring.member_mut(&id) {
                    member.state = MemberState::Active;
                    member.incarnation = incarnation;
                }
                let manager = self.build_manager(index, incarnation)?;
                self.nodes[index].manager = Some(manager);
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
        self.clean.values().map(Engine::late_dropped).sum()
    }

    fn state_event_count(&self) -> u64 {
        self.accepted.len() as u64
    }

    fn model_clock(&self) -> Option<FakeClock> {
        Some(self.clock.clone())
    }

    fn handles_durability(&self) -> bool {
        true
    }

    fn set_store_outage(&mut self, outage: bool) {
        self.store.set_outage(outage);
    }

    fn arm_lost_response(&mut self, operation: Operation, count: u64) {
        self.store.arm_lost_response(operation, count);
    }

    async fn tick(&mut self, now_ms: u64) -> Result<()> {
        for index in 0..self.nodes.len() {
            if self.nodes[index].node.state != NodeState::Alive {
                continue;
            }
            if self.nodes[index].manager.is_none() {
                self.rebuild_if_needed(index).await?;
                continue;
            }
            let result = {
                let manager = self.nodes[index].manager.as_ref().expect("checked");
                manager.tick(now_ms).await
            };
            match result {
                Ok(report) => {
                    if !report.fenced.is_empty() {
                        self.counters.fenced_appends = self
                            .counters
                            .fenced_appends
                            .saturating_add(report.fenced.len() as u64);
                    }
                }
                Err(error) => {
                    if error.is_fenced() {
                        self.counters.fenced_appends =
                            self.counters.fenced_appends.saturating_add(1);
                    }
                    // Upload failures are counted by the store. The uploader
                    // keeps unuploaded records buffered, so the next tick after
                    // the outage retries them.
                }
            }
        }
        Ok(())
    }

    async fn finish(&mut self, now_ms: u64) -> Result<()> {
        self.tick(now_ms).await
    }

    fn model_counters(&self) -> ModelCounters {
        let mut counters = self.counters.clone();
        counters.store_failures = self.store.store_failures();
        counters.lost_responses = self.store.lost_responses();
        counters
    }
}

fn is_retryable_store_error(error: &ShardError) -> bool {
    !error.is_fenced()
        && matches!(
            error,
            ShardError::Store(_)
                | ShardError::Results(_)
                | ShardError::Snapshot(_)
                | ShardError::Wal(aggbalancer_wal::WalError::Store(_))
        )
}
