//! Deterministic single-node shard lifecycle.
//!
//! [`ShardManager`] owns the shards assigned to one node by a ring document. It
//! is the integration point between placement, coordination, storage and
//! compute:
//!
//! * [`ShardManager::apply_ring`] is re-entrant. It computes the deterministic
//!   assignment with [`RendezvousPlacement`], recovers shards newly assigned to
//!   this node (snapshot plus WAL tail, sealing a previous owner), claims their
//!   manifests and only then serves them. Shards no longer assigned are
//!   drained, uploaded, snapshotted and released.
//! * [`aggbalancer_ingest::ShardSink::append`] serializes one shard's writers,
//!   appends to the local WAL, uploads according to the requested
//!   [`AckMode`], applies the events to the plan engine and writes closed
//!   windows to the result store.
//! * [`ShardManager::tick`] is caller-driven: it flushes uploads, checks fences
//!   and snapshots shards whose [`SnapshotPolicy`] is due. It never sleeps or
//!   reads a wall clock for scheduling.
//! * [`ShardManager::query`] merges live open rows with the closed result
//!   objects through [`aggbalancer_shard::query::query_engine`].
//!
//! Every fallible operation returns a typed [`ShardError`]. Ring changes,
//! missing manifests and corrupt snapshots/WAL objects never panic.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::atomic::{AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use aggbalancer_coord::{
    CoordError, DEFAULT_STALE_AFTER_MS, LeaseStore, Liveness, StalenessTracker,
};
use aggbalancer_core::{
    AckMode, Clock, Incarnation, NodeId, ObjectStore, RingDocument, ShardId, SystemClock,
};
use aggbalancer_ingest::{AppendAck, IngestError, IngestEvent, ShardSink};
use aggbalancer_placement::RendezvousPlacement;
use aggbalancer_plan::{CompiledPlan, Engine, Event as PlanEvent, OutputRow, Plan, PlanError};
use aggbalancer_wal::{
    LocalWal, Record, Uploader, UploaderConfig, WalConfig, WalError, encoded_len,
};
use thiserror::Error;
use tokio::sync::Mutex;

use crate::query::{self, QueryError};
use crate::results::{ResultError, write_closed_batch};
use aggbalancer_manifest::{
    Fence, Manifest, ManifestError, ManifestState, ManifestStore, SealOutcome, SnapshotPointer,
};
use aggbalancer_snapshot::Snapshot;
use aggbalancer_snapshot::SnapshotError;
use aggbalancer_snapshot::SnapshotPolicy;
use aggbalancer_snapshot::SnapshotStore;
use aggbalancer_snapshot::commit_snapshot;
use aggbalancer_snapshot::{RecoveryConfig, RecoveryReport, recover};

/// Lifecycle state of one shard on this node.
#[repr(u8)]
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ShardState {
    /// A cell was created but recovery has not started.
    Starting,
    /// The manifest/snapshot/WAL are being read before the claim.
    Recovering,
    /// The manifest is owned by this node and appends are accepted.
    Serving,
    /// The shard is being handed over: appends are rejected, then it is
    /// flushed, snapshotted and released.
    Draining,
    /// The shard is no longer served. This is terminal for a cell.
    Stopped,
    /// The writer discovered a newer owner/epoch or a seal collision. This is
    /// terminal for a cell; accepting writes has stopped.
    Fenced,
}

impl ShardState {
    /// Every state, in lifecycle order.
    pub const ALL: [Self; 6] = [
        Self::Starting,
        Self::Recovering,
        Self::Serving,
        Self::Draining,
        Self::Stopped,
        Self::Fenced,
    ];

    /// Stable lowercase name for metrics.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Starting => "starting",
            Self::Recovering => "recovering",
            Self::Serving => "serving",
            Self::Draining => "draining",
            Self::Stopped => "stopped",
            Self::Fenced => "fenced",
        }
    }

    fn from_u8(value: u8) -> Self {
        match value {
            0 => Self::Starting,
            1 => Self::Recovering,
            2 => Self::Serving,
            3 => Self::Draining,
            4 => Self::Stopped,
            _ => Self::Fenced,
        }
    }
}

impl std::fmt::Display for ShardState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Policy for one [`ShardManager`].
///
/// The snapshot policy and replay budget are the knobs from architecture
/// section 7. `stale_after_ms` is used only to *notice* a dead previous owner
/// sooner; the WAL seal makes the takeover safe even if the hint is wrong.
#[derive(Clone, Debug)]
pub struct ShardManagerConfig {
    /// Directory for this node's local WAL file.
    pub local_wal_dir: PathBuf,
    /// Local WAL size/sequence limits.
    pub wal_config: WalConfig,
    /// WAL uploader batching, interval and backpressure limits.
    pub uploader_config: UploaderConfig,
    /// When to snapshot a changed shard.
    pub snapshot_policy: SnapshotPolicy,
    /// Bounds applied to one recovery (and the optional seal slot).
    pub recovery_config: RecoveryConfig,
    /// A lease whose counter has not changed for this long is stale.
    pub stale_after_ms: u64,
    /// How many lost manifest claim races to retry before giving up.
    pub max_takeover_attempts: u32,
}

impl Default for ShardManagerConfig {
    fn default() -> Self {
        static NEXT_DIR: AtomicU64 = AtomicU64::new(0);
        let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        Self {
            local_wal_dir: std::env::temp_dir()
                .join(format!("aggbalancer-shard-{}-{id}", std::process::id())),
            wal_config: WalConfig::default(),
            uploader_config: UploaderConfig::default(),
            snapshot_policy: SnapshotPolicy::default(),
            recovery_config: RecoveryConfig::default(),
            stale_after_ms: DEFAULT_STALE_AFTER_MS,
            max_takeover_attempts: 4,
        }
    }
}

impl ShardManagerConfig {
    /// Create a configuration using `local_wal_dir`.
    pub fn new(local_wal_dir: impl Into<PathBuf>) -> Self {
        Self {
            local_wal_dir: local_wal_dir.into(),
            ..Self::default()
        }
    }

    /// Replace the snapshot policy.
    #[must_use]
    pub fn with_snapshot_policy(mut self, policy: SnapshotPolicy) -> Self {
        self.snapshot_policy = policy;
        self
    }

    /// Set the snapshot limits directly.
    #[must_use]
    pub fn with_snapshot_limits(mut self, max_log_bytes: u64, max_interval_ms: u64) -> Self {
        self.snapshot_policy = SnapshotPolicy::new(max_log_bytes, max_interval_ms);
        self
    }

    /// Replace the recovery budget.
    #[must_use]
    pub fn with_recovery_config(mut self, config: RecoveryConfig) -> Self {
        self.recovery_config = config;
        self
    }

    /// Replace the uploader configuration.
    #[must_use]
    pub fn with_uploader_config(mut self, config: UploaderConfig) -> Self {
        self.uploader_config = config;
        self
    }

    /// Replace the local WAL configuration.
    #[must_use]
    pub fn with_wal_config(mut self, config: WalConfig) -> Self {
        self.wal_config = config;
        self
    }

    /// Set the lease staleness hint.
    #[must_use]
    pub fn with_stale_after_ms(mut self, stale_after_ms: u64) -> Self {
        self.stale_after_ms = stale_after_ms;
        self
    }
}

/// What recovery did for one shard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveryStats {
    /// Snapshot/replay report from the snapshot layer.
    pub report: RecoveryReport,
    /// True when the previous owner's lease looked stale (or was missing).
    pub stale_owner: bool,
    /// Seal result for the previous owner's WAL, when sealing was attempted.
    pub seal: Option<SealOutcome>,
    /// Sequence at which the seal was placed.
    pub seal_seq: Option<u64>,
}

/// Observable state for one shard.
#[derive(Clone, Debug)]
pub struct ShardStatus {
    /// Shard id.
    pub shard: ShardId,
    /// Current lifecycle state.
    pub state: ShardState,
    /// Manifest epoch currently held, if the cell has one.
    pub epoch: Option<u64>,
    /// Owner recorded in the fence, if the cell has one.
    pub owner: Option<NodeId>,
    /// Writer incarnation recorded in the fence.
    pub incarnation: Option<Incarnation>,
    /// Highest local WAL sequence applied for this shard.
    pub last_seq: Option<u64>,
    /// Number of currently open `(window, group)` rows.
    pub open_windows: usize,
    /// Bytes appended since the last snapshot.
    pub bytes_since_snapshot: u64,
    /// Whether the shard changed since the last snapshot.
    pub changed_since_snapshot: bool,
    /// Recovery report, once the shard has recovered.
    pub recovery: Option<RecoveryStats>,
    /// Ring version that caused this cell's current assignment.
    pub ring_version: u64,
    /// State transitions observed for this cell, oldest first.
    pub history: Vec<ShardState>,
}

/// Monotonic per-shard append counters used to build load reports.
///
/// The counters are owned by the [`ShardManager`] incarnation. They start at
/// zero when a manager is created and are never persisted, so a node restart
/// (a new writer incarnation) starts a fresh series. They survive a shard
/// being recreated in the same manager, because they are keyed by shard rather
/// than by the current cell.
///
/// `state_bytes` is a cached, best-effort estimate of the shard's in-memory
/// engine state. It is refreshed only by [`ShardManager::refresh_state_bytes`]
/// (or after recovery), never on the append path.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShardLoadSample {
    /// Events successfully appended and applied since this manager started.
    pub events_appended: u64,
    /// Event payload bytes successfully appended since this manager started.
    pub bytes_appended: u64,
    /// Last known encoded engine-state size, or zero when not refreshed yet.
    pub state_bytes: u64,
}

impl ShardLoadSample {
    /// Computes the increment since `previous`.
    ///
    /// A missing previous sample (for example the first report interval) yields
    /// zero, not the lifetime totals. Shard counters are monotonic, so a
    /// counter that appears to go backwards (a restarted incarnation) also
    /// yields zero rather than a huge spike.
    #[must_use]
    pub fn delta_since(&self, previous: Option<&Self>) -> ShardLoadDelta {
        let Some(previous) = previous else {
            return ShardLoadDelta::default();
        };
        ShardLoadDelta {
            events: self
                .events_appended
                .saturating_sub(previous.events_appended),
            bytes: self.bytes_appended.saturating_sub(previous.bytes_appended),
            state_bytes: self.state_bytes,
        }
    }
}

/// Difference between two [`ShardLoadSample`] values.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ShardLoadDelta {
    /// Events appended in the interval.
    pub events: u64,
    /// Payload bytes appended in the interval.
    pub bytes: u64,
    /// Current state-size estimate (not a delta).
    pub state_bytes: u64,
}

#[derive(Debug, Default)]
struct ShardLoadCounters {
    events_appended: AtomicU64,
    bytes_appended: AtomicU64,
    state_bytes: AtomicU64,
}

impl ShardLoadCounters {
    fn sample(&self) -> ShardLoadSample {
        ShardLoadSample {
            events_appended: self.events_appended.load(Ordering::Relaxed),
            bytes_appended: self.bytes_appended.load(Ordering::Relaxed),
            state_bytes: self.state_bytes.load(Ordering::Relaxed),
        }
    }
}

/// Result of one [`ShardManager::tick`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TickReport {
    /// Number of upload objects flushed.
    pub uploaded_objects: usize,
    /// Number of records uploaded.
    pub records_uploaded: usize,
    /// Number of snapshots committed.
    pub snapshots: usize,
    /// Shards that transitioned to [`ShardState::Fenced`] during this tick.
    pub fenced: Vec<ShardId>,
    /// True when the uploader wrote at least one object.
    pub flushed: bool,
}

/// Every failure of the shard lifecycle, with no untrusted input panicking.
#[derive(Debug, Error)]
pub enum ShardError {
    /// This node does not currently own/serve the shard.
    #[error("node {node} is not the owner of shard {shard}; current owner {owner:?}")]
    NotOwner {
        /// Shard requested.
        shard: ShardId,
        /// Node that rejected the request.
        node: NodeId,
        /// Owner from the current assignment/fence, when known.
        owner: Option<NodeId>,
    },

    /// A shard exists on this node but is not accepting appends.
    #[error("shard {shard} is not serving (state {state})")]
    NotServing {
        /// Shard requested.
        shard: ShardId,
        /// Its current state.
        state: ShardState,
    },

    /// Placement failed.
    #[error("placement: {0}")]
    Placement(#[from] aggbalancer_core::Error),

    /// A manifest operation failed.
    #[error(transparent)]
    Manifest(#[from] ManifestError),

    /// Snapshot capture, storage, recovery or commit failed.
    #[error(transparent)]
    Snapshot(#[from] SnapshotError),

    /// Local WAL or upload failed.
    #[error(transparent)]
    Wal(#[from] WalError),

    /// The plan engine rejected an event or state.
    #[error(transparent)]
    Plan(#[from] PlanError),

    /// The object store failed outside a manifest/snapshot/WAL wrapper.
    #[error(transparent)]
    Store(#[from] aggbalancer_core::StoreError),

    /// A lease read failed.
    #[error(transparent)]
    Coord(#[from] CoordError),

    /// Event conversion failed.
    #[error(transparent)]
    Ingest(#[from] IngestError),

    /// The query path failed.
    #[error(transparent)]
    Query(#[from] QueryError),

    /// Writing a closed-window result failed.
    #[error(transparent)]
    Results(#[from] ResultError),

    /// The shard's internal lock was poisoned (only possible after a panic in
    /// unrelated code); reported rather than propagated.
    #[error("shard manager state is unavailable: {0}")]
    Internal(String),
}

impl ShardError {
    /// True when this failure means the writer was fenced or stopped serving.
    #[must_use]
    pub fn is_fenced(&self) -> bool {
        matches!(
            self,
            Self::Manifest(ManifestError::Fenced(_))
                | Self::Snapshot(SnapshotError::Manifest(ManifestError::Fenced(_)))
                | Self::NotServing {
                    state: ShardState::Fenced,
                    ..
                }
        )
    }
}

impl From<ShardError> for IngestError {
    fn from(error: ShardError) -> Self {
        match error {
            ShardError::NotOwner { shard, node, owner } => IngestError::OwnerUnavailable {
                shard,
                owner: owner.unwrap_or(node),
                retry_after_secs: 1,
            },
            ShardError::Manifest(ManifestError::Fenced(fenced)) => IngestError::OwnerUnavailable {
                shard: fenced.shard,
                owner: fenced.expected_owner,
                retry_after_secs: 1,
            },
            ShardError::Snapshot(SnapshotError::Manifest(ManifestError::Fenced(fenced))) => {
                IngestError::OwnerUnavailable {
                    shard: fenced.shard,
                    owner: fenced.expected_owner,
                    retry_after_secs: 1,
                }
            }
            ShardError::Wal(WalError::Backpressure { .. }) => IngestError::backpressure(1),
            ShardError::Wal(WalError::Store(store_error)) => {
                IngestError::object_store_unavailable(store_error.to_string())
            }
            ShardError::Store(store_error) => {
                IngestError::object_store_unavailable(store_error.to_string())
            }
            other => IngestError::sink(other.to_string()),
        }
    }
}

struct WalRuntime {
    local: LocalWal,
    uploader: Uploader,
}

struct ShardCell {
    shard: ShardId,
    state: ShardState,
    /// Atomic mirror so metrics can read state without awaiting a cell lock.
    state_atomic: Arc<AtomicU8>,
    /// Per-incarnation load counters, shared with the manager's snapshot map.
    load: Arc<ShardLoadCounters>,
    engine: Engine,
    fence: Option<Fence>,
    last_seq: Option<u64>,
    last_snapshot_mono: u64,
    bytes_since_snapshot: u64,
    changed_since_snapshot: bool,
    snapshot_n: u64,
    recovery: Option<RecoveryStats>,
    ring_version: u64,
    history: Vec<ShardState>,
}

impl ShardCell {
    fn new(
        shard: ShardId,
        plan: CompiledPlan,
        state_atomic: Arc<AtomicU8>,
        load: Arc<ShardLoadCounters>,
    ) -> Self {
        Self {
            shard,
            state: ShardState::Starting,
            state_atomic,
            load,
            engine: Engine::new(plan),
            fence: None,
            last_seq: None,
            last_snapshot_mono: 0,
            bytes_since_snapshot: 0,
            changed_since_snapshot: false,
            snapshot_n: 0,
            recovery: None,
            ring_version: 0,
            history: vec![ShardState::Starting],
        }
    }

    fn set_state(&mut self, state: ShardState) {
        self.state = state;
        self.state_atomic.store(state as u8, Ordering::SeqCst);
        if self.history.last() != Some(&state) {
            self.history.push(state);
        }
    }

    fn status(&self) -> ShardStatus {
        ShardStatus {
            shard: self.shard,
            state: self.state,
            epoch: self.fence.as_ref().map(|fence| fence.epoch),
            owner: self.fence.as_ref().map(|fence| fence.owner.clone()),
            incarnation: self.fence.as_ref().map(|fence| fence.incarnation),
            last_seq: self.last_seq,
            open_windows: self.engine.open_window_count(),
            bytes_since_snapshot: self.bytes_since_snapshot,
            changed_since_snapshot: self.changed_since_snapshot,
            recovery: self.recovery.clone(),
            ring_version: self.ring_version,
            history: self.history.clone(),
        }
    }
}

#[derive(Default)]
struct Inner {
    shards: BTreeMap<ShardId, Arc<Mutex<ShardCell>>>,
    states: BTreeMap<ShardId, Arc<AtomicU8>>,
    loads: BTreeMap<ShardId, Arc<ShardLoadCounters>>,
    ring: Option<RingDocument>,
    last_ring_version: Option<u64>,
}

/// One node's deterministic shard lifecycle manager.
///
/// The type is `Send + Sync` when the object store is, so it can be shared with
/// the ingest router directly (`Arc<ShardManager<_>>` implements
/// [`ShardSink`]).
pub struct ShardManager<S>
where
    S: ObjectStore + Clone + 'static,
{
    node: NodeId,
    incarnation: Incarnation,
    store: S,
    clock: Arc<dyn Clock>,
    placement: RendezvousPlacement,
    manifests: ManifestStore<S>,
    snapshots: SnapshotStore<S>,
    leases: LeaseStore,
    staleness: Mutex<StalenessTracker>,
    compiled_plan: CompiledPlan,
    config: ShardManagerConfig,
    inner: StdMutex<Inner>,
    ring_lock: Mutex<()>,
    wal: Mutex<WalRuntime>,
}

impl<S> ShardManager<S>
where
    S: ObjectStore + Clone + 'static,
{
    /// Create a manager using the host system clock.
    pub fn new(
        store: S,
        node: impl Into<NodeId>,
        incarnation: impl Into<Incarnation>,
        plan: Plan,
        config: ShardManagerConfig,
    ) -> Result<Self, ShardError> {
        let compiled_plan = plan.compile()?;
        Self::from_compiled_plan(
            store,
            Arc::new(SystemClock),
            node,
            incarnation,
            compiled_plan,
            config,
        )
    }

    /// Create a manager using an already compiled plan and the host clock.
    pub fn from_compiled_plan(
        store: S,
        clock: Arc<dyn Clock>,
        node: impl Into<NodeId>,
        incarnation: impl Into<Incarnation>,
        plan: CompiledPlan,
        config: ShardManagerConfig,
    ) -> Result<Self, ShardError> {
        let node = node.into();
        let incarnation = incarnation.into();
        // A snapshot that covers no local record uses `covered_seq = 0`, and
        // recovery replays from `covered_seq + 1`. Starting a fresh local WAL
        // at sequence 1 keeps an empty snapshot from accidentally covering the
        // first record.
        let mut local_wal_config = config.wal_config.clone();
        if local_wal_config.start_seq == 0 {
            local_wal_config.start_seq = 1;
        }
        let local = LocalWal::open(&config.local_wal_dir, incarnation, local_wal_config)?;
        let uploader = Uploader::new(
            &store,
            node.clone(),
            incarnation,
            config.uploader_config.clone(),
        );
        let store_arc: Arc<dyn ObjectStore> = Arc::new(store.clone());
        let leases = LeaseStore::new(store_arc, clock.clone());
        let staleness = StalenessTracker::with_timeout(config.stale_after_ms);
        Ok(Self {
            node,
            incarnation,
            manifests: ManifestStore::new(store.clone()),
            snapshots: SnapshotStore::new(store.clone()),
            store,
            clock,
            placement: RendezvousPlacement,
            leases,
            staleness: Mutex::new(staleness),
            compiled_plan: plan,
            config,
            inner: StdMutex::new(Inner::default()),
            ring_lock: Mutex::new(()),
            wal: Mutex::new(WalRuntime { local, uploader }),
        })
    }

    /// Node id used in WAL keys and manifests.
    #[must_use]
    pub fn node(&self) -> &NodeId {
        &self.node
    }

    /// Writer incarnation used in WAL keys and manifests.
    #[must_use]
    pub fn incarnation(&self) -> Incarnation {
        self.incarnation
    }

    /// Active configuration.
    #[must_use]
    pub fn config(&self) -> &ShardManagerConfig {
        &self.config
    }

    /// Borrow the manifest store.
    #[must_use]
    pub fn manifests(&self) -> &ManifestStore<S> {
        &self.manifests
    }

    /// Borrow the snapshot store.
    #[must_use]
    pub fn snapshots(&self) -> &SnapshotStore<S> {
        &self.snapshots
    }

    /// Borrow the shared object store.
    #[must_use]
    pub fn store(&self) -> &S {
        &self.store
    }

    fn inner(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn cell_handle(&self, shard: ShardId) -> Option<Arc<Mutex<ShardCell>>> {
        self.inner().shards.get(&shard).cloned()
    }

    fn owner_for(&self, shard: ShardId) -> Option<NodeId> {
        let ring = self.inner().ring.clone()?;
        self.placement
            .assign(&ring)
            .ok()
            .and_then(|assignment| assignment.get(shard as usize).cloned())
    }

    /// Current state of one shard. This is a cheap metric read; it does not
    /// await an in-flight append.
    #[must_use]
    pub fn shard_state(&self, shard: ShardId) -> Option<ShardState> {
        self.inner()
            .states
            .get(&shard)
            .map(|state| ShardState::from_u8(state.load(Ordering::SeqCst)))
    }

    /// State counts keyed by lifecycle state, for metrics.
    #[must_use]
    pub fn state_counts(&self) -> BTreeMap<ShardState, usize> {
        let mut counts = BTreeMap::new();
        for state in self.inner().states.values() {
            let state = ShardState::from_u8(state.load(Ordering::SeqCst));
            *counts.entry(state).or_insert(0) += 1;
        }
        counts
    }

    /// Shard ids currently present on this node.
    #[must_use]
    pub fn shard_ids(&self) -> Vec<ShardId> {
        self.inner().shards.keys().copied().collect()
    }

    /// Ring version of the most recent [`ShardManager::apply_ring`], if any.
    #[must_use]
    pub fn ring_version(&self) -> Option<u64> {
        self.inner().last_ring_version
    }

    /// Per-shard append counters for shards this node is currently serving.
    ///
    /// This is a cheap synchronous read over atomics; it never awaits an
    /// in-flight append and never serializes engine state. `state_bytes` is the
    /// last cached estimate (zero until [`ShardManager::refresh_state_bytes`]
    /// has run). Counters are monotonic for this manager incarnation and reset
    /// when a new [`ShardManager`] is created after a node restart.
    #[must_use]
    pub fn load_snapshot(&self) -> BTreeMap<ShardId, ShardLoadSample> {
        let inner = self.inner();
        let mut samples = BTreeMap::new();
        for (shard, counters) in &inner.loads {
            let serving = inner.states.get(shard).is_some_and(|state| {
                ShardState::from_u8(state.load(Ordering::SeqCst)) == ShardState::Serving
            });
            if serving {
                samples.insert(*shard, counters.sample());
            }
        }
        samples
    }

    /// Refreshes the cached `state_bytes` estimate for every serving shard.
    ///
    /// This takes each shard's engine lock once and encodes its canonical state.
    /// It is intended for the load reporter's ten-second cadence, not for the
    /// append path; failures to acquire a lock cannot occur here because the
    /// cell map holds strong references.
    pub async fn refresh_state_bytes(&self) {
        let cells: Vec<(ShardId, Arc<Mutex<ShardCell>>)> = self
            .inner()
            .shards
            .iter()
            .map(|(shard, cell)| (*shard, Arc::clone(cell)))
            .collect();
        for (_shard, cell) in cells {
            let guard = cell.lock().await;
            if guard.state != ShardState::Serving {
                continue;
            }
            let bytes = guard.engine.snapshot_state().len() as u64;
            guard.load.state_bytes.store(bytes, Ordering::Relaxed);
        }
    }

    /// Detailed status for one shard.
    pub async fn status(&self, shard: ShardId) -> Option<ShardStatus> {
        let cell = self.cell_handle(shard)?;
        let guard = cell.lock().await;
        Some(guard.status())
    }

    /// Recovery report for one shard, if it has recovered.
    pub async fn recovery_report(&self, shard: ShardId) -> Option<RecoveryReport> {
        let cell = self.cell_handle(shard)?;
        let guard = cell.lock().await;
        guard
            .recovery
            .as_ref()
            .map(|recovery| recovery.report.clone())
    }

    /// Canonical engine state bytes for one shard.
    ///
    /// Useful for the simulation/integration invariant "recovered state equals
    /// a clean replay".
    pub async fn engine_snapshot_state(&self, shard: ShardId) -> Option<Vec<u8>> {
        let cell = self.cell_handle(shard)?;
        let guard = cell.lock().await;
        Some(guard.engine.snapshot_state())
    }

    /// Apply a ring document: recover newly assigned shards and hand over
    /// shards this node no longer owns.
    ///
    /// The operation is serialized internally and is idempotent for the same
    /// document: a shard that is already serving is never recovered or started
    /// twice. A failed recovery leaves the cell `Stopped` (or `Fenced`) and
    /// returns the typed error; no partial worker keeps serving.
    pub async fn apply_ring(&self, ring: &RingDocument) -> Result<(), ShardError> {
        let _guard = self.ring_lock.lock().await;
        let assignment = self.placement.assign(ring)?;
        let assigned: BTreeSet<ShardId> = assignment
            .iter()
            .enumerate()
            .filter_map(|(shard, owner)| (owner == &self.node).then_some(shard as ShardId))
            .collect();

        let existing: Vec<(ShardId, Arc<Mutex<ShardCell>>)> = self
            .inner()
            .shards
            .iter()
            .map(|(shard, cell)| (*shard, Arc::clone(cell)))
            .collect();

        for (shard, cell) in &existing {
            if assigned.contains(shard) {
                continue;
            }
            let mut guard = cell.lock().await;
            match guard.state {
                ShardState::Starting | ShardState::Recovering | ShardState::Serving => {
                    self.handover_locked(*shard, &mut guard, ring.version.0)
                        .await?;
                }
                ShardState::Draining | ShardState::Stopped | ShardState::Fenced => {}
            }
        }

        for shard in assigned {
            let existing = self.cell_handle(shard);
            if let Some(cell) = &existing {
                let guard = cell.lock().await;
                let restart = match guard.state {
                    ShardState::Starting | ShardState::Recovering | ShardState::Serving => false,
                    ShardState::Draining => false,
                    ShardState::Stopped | ShardState::Fenced => {
                        guard.ring_version != ring.version.0
                    }
                };
                if !restart {
                    continue;
                }
            }

            let state_atomic = Arc::new(AtomicU8::new(ShardState::Starting as u8));
            let load = self
                .inner()
                .loads
                .entry(shard)
                .or_insert_with(|| Arc::new(ShardLoadCounters::default()))
                .clone();
            let cell = Arc::new(Mutex::new(ShardCell::new(
                shard,
                self.compiled_plan.clone(),
                Arc::clone(&state_atomic),
                load,
            )));
            {
                let mut inner = self.inner();
                inner.shards.insert(shard, Arc::clone(&cell));
                inner.states.insert(shard, state_atomic);
                inner.last_ring_version = Some(ring.version.0);
            }
            let mut guard = cell.lock().await;
            guard.ring_version = ring.version.0;
            if let Err(error) = self.recover_locked(shard, &mut guard).await {
                guard.set_state(if error.is_fenced() {
                    ShardState::Fenced
                } else {
                    ShardState::Stopped
                });
                return Err(error);
            }
        }

        let mut inner = self.inner();
        inner.ring = Some(ring.clone());
        inner.last_ring_version = Some(ring.version.0);
        Ok(())
    }

    async fn recover_locked(&self, shard: ShardId, cell: &mut ShardCell) -> Result<(), ShardError> {
        cell.set_state(ShardState::Recovering);
        let attempts = self.config.max_takeover_attempts.max(1);

        for attempt in 0..attempts {
            let previous = self.manifests.read_optional(shard).await?;
            let owned_by_self = previous
                .as_ref()
                .is_some_and(|manifest| manifest.is_owned_by(&self.node, self.incarnation));
            let stale_owner = match &previous {
                Some(manifest) if !owned_by_self => self.owner_is_stale(&manifest.owner).await?,
                _ => false,
            };
            let should_seal = previous.as_ref().is_some_and(|manifest| {
                manifest.state != ManifestState::Released && !owned_by_self
            });

            let mut recovery_config = self.config.recovery_config;
            let mut seal_seq = None;
            if should_seal {
                if let Some(manifest) = &previous {
                    let next = self.next_wal_seq(manifest).await?;
                    recovery_config.seal_previous_owner_at = Some(next);
                    seal_seq = Some(next);
                }
            } else {
                recovery_config.seal_previous_owner_at = None;
            }

            // Recover before claiming, so a failed replay can never expose a
            // shard that is marked owned but has incomplete state.
            let recovery =
                recover(&self.snapshots, &self.manifests, shard, &recovery_config).await?;

            let mut engine = Engine::new(self.compiled_plan.clone());
            let mut closed_rows: Vec<OutputRow> = Vec::new();
            recovery.apply_to(&mut engine, |engine, record| {
                let event = plan_event_from_record(record)
                    .map_err(|error| SnapshotError::Replay(error.to_string()))?;
                let rows = engine.push(event)?;
                closed_rows.extend(rows);
                Ok(())
            })?;
            if !closed_rows.is_empty() {
                write_closed_batch(&self.store, shard, closed_rows).await?;
            }

            // A claim keeps the previous owner's snapshot pointer. That pointer's
            // `covered_seq` is in the previous writer's WAL coordinate, while
            // this incarnation's WAL starts at 1. If we served without replacing
            // the pointer, a later crash would replay this writer's records from
            // the wrong sequence. Recover the tail into a snapshot owned by this
            // incarnation before serving whenever a pointer or replayed tail
            // exists.
            let needs_ownership_snapshot = previous
                .as_ref()
                .is_some_and(|manifest| manifest.snapshot.is_some())
                || recovery.report().records_replayed > 0;

            match self
                .manifests
                .claim(shard, self.node.clone(), self.incarnation)
                .await
            {
                Ok(manifest) => {
                    let state_bytes = engine.snapshot_state().len() as u64;
                    cell.engine = engine;
                    cell.load.state_bytes.store(state_bytes, Ordering::Relaxed);
                    cell.fence = Some(manifest.fence());
                    cell.last_seq = Some(0);
                    cell.last_snapshot_mono = self.clock.monotonic_millis();
                    cell.bytes_since_snapshot = 0;
                    cell.changed_since_snapshot = false;
                    cell.recovery = Some(RecoveryStats {
                        report: recovery.report().clone(),
                        stale_owner,
                        seal: recovery.report().seal,
                        seal_seq,
                    });
                    if needs_ownership_snapshot {
                        self.snapshot_locked(shard, cell, self.clock.monotonic_millis())
                            .await?;
                    }
                    cell.set_state(ShardState::Serving);
                    return Ok(());
                }
                Err(ManifestError::LostRace { .. }) if attempt + 1 < attempts => continue,
                Err(error) => return Err(error.into()),
            }
        }
        Err(ShardError::Internal(
            "manifest claim lost every takeover attempt".to_owned(),
        ))
    }

    async fn owner_is_stale(&self, owner: &NodeId) -> Result<bool, ShardError> {
        match self.leases.read(owner).await? {
            None => Ok(true),
            Some(lease) => {
                let stale = {
                    let mut tracker = self.staleness.lock().await;
                    tracker.observe(&lease, self.clock.monotonic_millis()) == Liveness::Stale
                };
                if stale {
                    return Ok(true);
                }
                // `written_at_ms` is only a failover-latency hint. If it is
                // clearly older than the timeout, notice a dead writer on the
                // first observation; safety still comes from the seal/epoch.
                let wall = self.clock.wall_millis();
                Ok(lease.written_at_ms != 0
                    && wall.saturating_sub(lease.written_at_ms)
                        >= self.config.stale_after_ms.max(1))
            }
        }
    }

    async fn next_wal_seq(&self, previous: &Manifest) -> Result<u64, ShardError> {
        let prefix = format!("wal/{}/{}/", previous.owner, previous.incarnation.0);
        let objects = self.store.list(&prefix).await?;
        let mut highest: Option<u64> = None;
        for object in objects {
            let name = object.key.rsplit('/').next().unwrap_or_default();
            let name = name.strip_suffix(".seal").unwrap_or(name);
            if let Ok(seq) = name.parse::<u64>() {
                highest = Some(highest.map_or(seq, |current| current.max(seq)));
            }
        }
        let mut next = highest.map_or(0, |seq| seq.saturating_add(1));
        if let Some(pointer) = &previous.snapshot {
            next = next.max(pointer.covered_seq.saturating_add(1));
        }
        Ok(next)
    }

    async fn handover_locked(
        &self,
        shard: ShardId,
        cell: &mut ShardCell,
        ring_version: u64,
    ) -> Result<(), ShardError> {
        if matches!(cell.state, ShardState::Stopped | ShardState::Fenced) {
            return Ok(());
        }
        cell.set_state(ShardState::Draining);
        let now = self.clock.monotonic_millis();

        let Some(fence) = cell.fence.clone() else {
            cell.set_state(ShardState::Stopped);
            cell.ring_version = ring_version;
            return Ok(());
        };

        if let Err(error) = fence.check(&self.store).await {
            cell.set_state(ShardState::Fenced);
            return Err(error.into());
        }

        // Stop accepting (state is Draining), flush every buffered record and
        // only then snapshot. The snapshot therefore covers everything the old
        // owner acknowledged; the new owner has nothing to replay.
        let flush = {
            let mut wal = self.wal.lock().await;
            wal.uploader.flush_at(now).await
        };
        match flush {
            Ok(_) => {}
            Err(WalError::Fenced { key }) => {
                cell.set_state(ShardState::Fenced);
                return Err(fence.upload_collision(key).into());
            }
            Err(error) => return Err(error.into()),
        }

        self.snapshot_locked(shard, cell, now).await?;

        let fence = cell
            .fence
            .clone()
            .ok_or_else(|| ShardError::Internal("handover lost its fence".to_owned()))?;
        match self
            .manifests
            .release_at(
                shard,
                fence.owner.clone(),
                fence.incarnation,
                self.clock.wall_millis(),
            )
            .await
        {
            Ok(_) => {
                cell.fence = None;
                cell.ring_version = ring_version;
                cell.set_state(ShardState::Stopped);
                Ok(())
            }
            Err(error) => {
                if matches!(error, ManifestError::Fenced(_)) {
                    cell.set_state(ShardState::Fenced);
                }
                Err(error.into())
            }
        }
    }

    async fn snapshot_locked(
        &self,
        shard: ShardId,
        cell: &mut ShardCell,
        now_monotonic_ms: u64,
    ) -> Result<(), ShardError> {
        let Some(fence) = cell.fence.clone() else {
            return Ok(());
        };
        if let Err(error) = fence.check(&self.store).await {
            if matches!(error, ManifestError::Fenced(_)) {
                cell.set_state(ShardState::Fenced);
            }
            return Err(error.into());
        }

        let snapshot = Snapshot::capture(
            shard,
            fence.epoch,
            cell.last_seq.unwrap_or(0),
            cell.engine.watermark().unwrap_or(0),
            &cell.engine,
        );
        let n = cell.snapshot_n;
        cell.snapshot_n = cell.snapshot_n.saturating_add(1);
        let pointer = self.snapshots.publish(&snapshot, n, 0).await?;
        match commit_snapshot(
            &self.manifests,
            shard,
            fence.owner.clone(),
            fence.incarnation,
            fence.epoch,
            pointer,
        )
        .await
        {
            Ok(manifest) => {
                cell.fence = Some(manifest.fence());
                cell.last_snapshot_mono = now_monotonic_ms;
                cell.bytes_since_snapshot = 0;
                cell.changed_since_snapshot = false;
                Ok(())
            }
            Err(SnapshotError::Manifest(ManifestError::Fenced(fenced))) => {
                cell.set_state(ShardState::Fenced);
                Err(ManifestError::Fenced(fenced).into())
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Drive upload flushes, lease/fence checks and snapshot cadence.
    ///
    /// `now_monotonic_ms` is the caller's monotonic clock. No wall clock is
    /// used for scheduling and no sleep happens here.
    pub async fn tick(&self, now_monotonic_ms: u64) -> Result<TickReport, ShardError> {
        let cells: Vec<(ShardId, Arc<Mutex<ShardCell>>)> = self
            .inner()
            .shards
            .iter()
            .map(|(shard, cell)| (*shard, Arc::clone(cell)))
            .collect();
        let mut report = TickReport::default();

        // Fence checks happen before any upload for this tick.
        for (shard, cell) in &cells {
            let mut guard = cell.lock().await;
            if guard.state != ShardState::Serving {
                continue;
            }
            if let Some(fence) = guard.fence.clone()
                && let Err(error) = fence.check(&self.store).await
            {
                if matches!(error, ManifestError::Fenced(_)) {
                    guard.set_state(ShardState::Fenced);
                    report.fenced.push(*shard);
                }
                return Err(error.into());
            }
        }

        let mut due = Vec::new();
        for (shard, cell) in &cells {
            let guard = cell.lock().await;
            if guard.state != ShardState::Serving || guard.fence.is_none() {
                continue;
            }
            let elapsed = now_monotonic_ms.saturating_sub(guard.last_snapshot_mono);
            if self.config.snapshot_policy.should_snapshot(
                guard.bytes_since_snapshot,
                elapsed,
                guard.changed_since_snapshot,
            ) {
                due.push(*shard);
            }
        }

        let flush = {
            let mut wal = self.wal.lock().await;
            if due.is_empty() {
                wal.uploader.maybe_flush(now_monotonic_ms).await
            } else {
                // A snapshot must only cover uploaded records for this
                // incarnation; force the buffered WAL out first.
                wal.uploader.flush_at(now_monotonic_ms).await
            }
        };
        match flush {
            Ok(outcome) => {
                report.uploaded_objects = outcome.objects.len();
                report.records_uploaded = outcome.records_uploaded;
                report.flushed = !outcome.is_empty();
            }
            Err(WalError::Fenced { key }) => {
                let mut first: Option<Fence> = None;
                for (shard, cell) in &cells {
                    let mut guard = cell.lock().await;
                    if guard.state == ShardState::Serving
                        && let Some(fence) = guard.fence.clone()
                    {
                        if first.is_none() {
                            first = Some(fence);
                        }
                        guard.set_state(ShardState::Fenced);
                        report.fenced.push(*shard);
                    }
                }
                return Err(first
                    .map(|fence| fence.upload_collision(key).into())
                    .unwrap_or_else(|| {
                        ShardError::Internal("upload collision without a fence".to_owned())
                    }));
            }
            Err(error) => return Err(error.into()),
        }

        for shard in due {
            let Some(cell) = self.cell_handle(shard) else {
                continue;
            };
            let mut guard = cell.lock().await;
            if guard.state != ShardState::Serving {
                continue;
            }
            self.snapshot_locked(shard, &mut guard, now_monotonic_ms)
                .await?;
            report.snapshots += 1;
        }

        Ok(report)
    }

    /// Append an already-deduplicated batch for `(tenant, stream)`.
    ///
    /// The shard's single-writer lock is held across WAL append, uploader
    /// submission and engine application. Returning `Err` means the caller must
    /// not acknowledge the batch; returning `Ok` means every event was written
    /// according to `ack` and applied exactly once.
    pub async fn append(
        &self,
        _tenant: &aggbalancer_core::TenantId,
        _stream: &aggbalancer_core::StreamName,
        shard: ShardId,
        events: &[IngestEvent],
        ack: AckMode,
    ) -> Result<AppendAck, ShardError> {
        if events.is_empty() {
            return Ok(AppendAck::new(0, 0));
        }

        let cell = self
            .cell_handle(shard)
            .ok_or_else(|| ShardError::NotOwner {
                shard,
                node: self.node.clone(),
                owner: self.owner_for(shard),
            })?;
        let mut guard = cell.lock().await;
        if guard.state != ShardState::Serving {
            return Err(ShardError::NotOwner {
                shard,
                node: self.node.clone(),
                owner: guard.fence.as_ref().map(|fence| fence.owner.clone()),
            });
        }
        let fence = guard.fence.clone().ok_or_else(|| ShardError::NotOwner {
            shard,
            node: self.node.clone(),
            owner: None,
        })?;
        if let Err(error) = fence.check(&self.store).await {
            if matches!(error, ManifestError::Fenced(_)) {
                guard.set_state(ShardState::Fenced);
            }
            return Err(error.into());
        }

        // Convert and validate the whole batch before touching the WAL. The
        // engine is deterministic, so a scratch engine restored from the
        // current state proves the apply cannot fail halfway through.
        let plan_events: Vec<PlanEvent> = events
            .iter()
            .map(IngestEvent::to_plan_event)
            .collect::<Result<_, _>>()?;
        let before_state = guard.engine.snapshot_state();
        {
            let mut validation = Engine::new(self.compiled_plan.clone());
            validation.restore_state(&before_state)?;
            for event in &plan_events {
                let _ = validation.push(event.clone())?;
            }
        }

        let records: Vec<Record> = events.iter().map(|event| event.to_record(shard)).collect();
        let bytes: u64 = records
            .iter()
            .map(|record| encoded_len(record).unwrap_or(record.payload.len()) as u64)
            .fold(0u64, u64::saturating_add);
        let payload_bytes: u64 = records
            .iter()
            .map(|record| record.payload.len() as u64)
            .fold(0u64, u64::saturating_add);

        let append_outcome = {
            let mut wal = self.wal.lock().await;
            let outcome = wal.local.append(&records, ack)?;
            let Some(range) = outcome.range else {
                return Ok(AppendAck::new(0, 0));
            };
            let sequenced: Vec<Record> = records
                .iter()
                .enumerate()
                .map(|(index, record)| {
                    let mut record = record.clone();
                    record.seq = range.first.saturating_add(index as u64);
                    record
                })
                .collect();
            match wal.uploader.submit(&sequenced, ack).await {
                Ok(_) => {}
                Err(WalError::Fenced { key }) => {
                    drop(wal);
                    guard.set_state(ShardState::Fenced);
                    return Err(fence.upload_collision(key).into());
                }
                Err(error) => return Err(error.into()),
            }
            outcome
        };

        let mut closed_rows = Vec::new();
        let applied = (|| -> Result<(), PlanError> {
            for event in plan_events {
                let rows = guard.engine.push(event)?;
                closed_rows.extend(rows);
            }
            Ok(())
        })();
        if let Err(error) = applied {
            guard.engine.restore_state(&before_state)?;
            return Err(error.into());
        }
        if !closed_rows.is_empty()
            && let Err(error) = write_closed_batch(&self.store, shard, closed_rows).await
        {
            // The WAL remains durable, but the live engine must not expose a
            // half-written result transition. Restore the pre-batch state and
            // report the failure without acknowledging.
            guard.engine.restore_state(&before_state)?;
            return Err(error.into());
        }

        guard.last_seq = append_outcome.range.map(|range| range.last);
        guard.bytes_since_snapshot = guard.bytes_since_snapshot.saturating_add(bytes);
        guard.changed_since_snapshot = true;
        guard
            .load
            .events_appended
            .fetch_add(events.len() as u64, Ordering::Relaxed);
        guard
            .load
            .bytes_appended
            .fetch_add(payload_bytes, Ordering::Relaxed);
        Ok(AppendAck::accepted(events.len()))
    }

    /// Query one shard, merging open engine rows with closed result objects.
    pub async fn query(
        &self,
        view: &str,
        shard: ShardId,
        from_ms: i64,
        to_ms: i64,
    ) -> Result<Vec<OutputRow>, ShardError> {
        let cell = self
            .cell_handle(shard)
            .ok_or_else(|| ShardError::NotOwner {
                shard,
                node: self.node.clone(),
                owner: self.owner_for(shard),
            })?;
        let guard = cell.lock().await;
        let rows =
            query::query_engine(&self.store, view, shard, from_ms, to_ms, &guard.engine).await?;
        Ok(rows)
    }
}

fn plan_event_from_record(record: &Record) -> Result<PlanEvent, ShardError> {
    let event_id = record
        .event_id
        .as_ref()
        .map(|bytes| String::from_utf8_lossy(bytes).into_owned());
    IngestEvent::new(record.event_time_ms, event_id, record.payload.clone())
        .to_plan_event()
        .map_err(ShardError::from)
}

impl<S> ShardSink for ShardManager<S>
where
    S: ObjectStore + Clone + 'static,
{
    fn append<'life0, 'life1, 'life2, 'life3, 'async_trait>(
        &'life0 self,
        tenant: &'life1 aggbalancer_core::TenantId,
        stream: &'life2 aggbalancer_core::StreamName,
        shard: ShardId,
        events: &'life3 [IngestEvent],
        ack: AckMode,
    ) -> Pin<
        Box<dyn std::future::Future<Output = Result<AppendAck, IngestError>> + Send + 'async_trait>,
    >
    where
        'life0: 'async_trait,
        'life1: 'async_trait,
        'life2: 'async_trait,
        'life3: 'async_trait,
        Self: 'async_trait,
    {
        Box::pin(async move {
            ShardManager::append(self, tenant, stream, shard, events, ack)
                .await
                .map_err(IngestError::from)
        })
    }
}

/// Convert a manifest pointer to the snapshot pointer type used by commits.
///
/// This is a small helper for callers that already have a pointer but want to
/// keep the lifecycle imports explicit.
#[must_use]
pub const fn snapshot_pointer(pointer: SnapshotPointer) -> SnapshotPointer {
    pointer
}
