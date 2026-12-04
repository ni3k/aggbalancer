//! The running node: store/ring bootstrap plus the background loops.
//!
//! This module is the only place in the daemon that uses real time. Everything
//! it drives (`ShardManager`, `LeaseStore`, `Controller`) takes caller-supplied
//! clock values, so the lifecycle itself stays deterministic.

use std::sync::Arc;
use std::time::Duration;

use aggbalancer_balancer::LoadStore;
use aggbalancer_coord::{
    Controller, HEARTBEAT_INTERVAL_MS, Lease, LeaseStore, RingStore, RingWatcher, lease_key,
};
use aggbalancer_core::{
    Clock, Incarnation, Member, MemberState, NodeId, ObjectStore, RingDocument, SystemClock,
};
use aggbalancer_ingest::SharedRing;
use aggbalancer_metrics::{Metrics, shard_state};
use aggbalancer_objstore::{LocalStore, MemoryStore};
use aggbalancer_plan::{AggregateSpec, Plan};
use aggbalancer_shard::{ShardManager, ShardManagerConfig, ShardState};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::balancer::{BalancerAdapter, BalancerMetrics};
use crate::config::{Config, StoreSpec};
use crate::error::DaemonError;
use crate::load::{LOAD_REPORT_INTERVAL_MS, LoadReporter};
use crate::store::SharedStore;

/// Default tumbling window of the demo plan.
pub const DEMO_WINDOW_MS: i64 = 60_000;

/// Lifecycle cadence: fast enough to flush a 250 ms uploader promptly without
/// busy-looping.
pub const LIFECYCLE_TICK_MS: u64 = 100;

/// Ring polling cadence from architecture section 6.
pub const RING_POLL_INTERVAL_MS: u64 = 1_000;

/// Controller reconcile cadence.
pub const CONTROLLER_INTERVAL_MS: u64 = 1_000;

/// Build the demo plan: one `count(*)` per 60-second tumbling window.
///
/// The plan carries no filter, so every valid NDJSON event contributes to the
/// window. This is the minimal `count` example from the issue; the architecture
/// SQL example is a front-end concern in `aggbalancer-sql`.
pub fn default_plan(stream: &str, view: &str) -> Result<Plan, aggbalancer_plan::PlanError> {
    Plan::builder(stream)
        .tumbling(DEMO_WINDOW_MS)
        .aggregate(Vec::new(), vec![AggregateSpec::count_all("count")])
        .sink(view)
        .build()
}

/// Open the object store named by a [`StoreSpec`].
pub async fn open_store(spec: &StoreSpec) -> Result<SharedStore, DaemonError> {
    match spec {
        StoreSpec::Memory => Ok(SharedStore::new(MemoryStore::new())),
        StoreSpec::Local(path) => LocalStore::open(path)
            .map(SharedStore::new)
            .map_err(DaemonError::from),
        StoreSpec::S3 { bucket, endpoint } => open_s3(bucket, endpoint).await,
    }
}

#[cfg(feature = "s3")]
async fn open_s3(bucket: &str, endpoint: &Option<String>) -> Result<SharedStore, DaemonError> {
    use aggbalancer_objstore::{S3Config, S3Store};

    let region = std::env::var("AWS_REGION")
        .or_else(|_| std::env::var("AWS_DEFAULT_REGION"))
        .unwrap_or_else(|_| "us-east-1".to_owned());
    let mut config = S3Config::new(bucket.to_owned(), region);
    if let Some(endpoint) = endpoint {
        config = config
            .with_endpoint(endpoint.clone())
            .with_force_path_style(true);
    }
    let store = S3Store::connect(config).await?;
    Ok(SharedStore::new(store))
}

#[cfg(not(feature = "s3"))]
async fn open_s3(_bucket: &str, _endpoint: &Option<String>) -> Result<SharedStore, DaemonError> {
    Err(DaemonError::UnsupportedStore {
        backend: "s3".to_owned(),
        message: "the default build is a documented S3 stub; rebuild aggbalancerd with \
                  `--features s3` and provide AWS credentials (environment, profile or \
                  instance role)"
            .to_owned(),
    })
}

/// A started node with its background loops.
///
/// Drop without calling [`RunningNode::shutdown`] stops the loops via the watch
/// channel, but only an explicit shutdown flushes, releases shards and removes
/// the node lease.
pub struct RunningNode {
    config: Config,
    store: SharedStore,
    ring: SharedRing,
    manager: Arc<ShardManager<SharedStore>>,
    metrics: Metrics,
    balancer_metrics: BalancerMetrics,
    leases: LeaseStore,
    clock: Arc<dyn Clock>,
    incarnation: Incarnation,
    shutdown_tx: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
    shutdown: bool,
}

impl RunningNode {
    /// Open the configured store and start a node.
    pub async fn start(config: Config) -> Result<Self, DaemonError> {
        let store = open_store(&config.store).await?;
        Self::start_with_store(config, store).await
    }

    /// Start a node over an already-open store.
    ///
    /// This is the test seam: callers can keep a clone of [`MemoryStore`] and
    /// inspect leases, manifests or WAL objects after shutdown.
    pub async fn start_with_store(config: Config, store: SharedStore) -> Result<Self, DaemonError> {
        let clock: Arc<dyn Clock> = Arc::new(SystemClock);
        let incarnation = Incarnation(
            config
                .incarnation
                .unwrap_or_else(|| clock.wall_millis().max(1)),
        );

        let ring_store = RingStore::new(store.arc());
        let ring = load_or_init_ring(&ring_store, &config, incarnation).await?;

        // Register metrics before anything can fail after the lease is created.
        let metrics =
            Metrics::try_new().map_err(|error| DaemonError::Metrics(error.to_string()))?;
        let balancer_metrics =
            BalancerMetrics::try_new().map_err(|error| DaemonError::Metrics(error.to_string()))?;

        std::fs::create_dir_all(&config.wal_dir)?;
        let plan = default_plan(&config.stream, &config.view)?;
        let manager_config = ShardManagerConfig::new(&config.wal_dir);
        let manager = Arc::new(ShardManager::new(
            store.clone(),
            config.node_id.clone(),
            incarnation,
            plan,
            manager_config,
        )?);

        let leases = LeaseStore::new(store.arc(), clock.clone());
        create_lease(&leases, &store, &config, incarnation).await?;

        // From here on a failure must remove the lease we just created.
        if let Err(error) = manager.apply_ring(&ring).await {
            let _ = store.delete(&lease_key(&config.node_id)).await;
            return Err(error.into());
        }

        publish_shard_metrics(&metrics, &manager);
        let ring_view = SharedRing::new(ring);

        let (shutdown_tx, _) = watch::channel(false);
        let mut tasks = vec![
            spawn_lease_loop(
                shutdown_tx.subscribe(),
                leases.clone(),
                config.node_id.clone(),
                config.bind.to_string(),
                incarnation,
            ),
            spawn_ring_loop(
                shutdown_tx.subscribe(),
                store.clone(),
                Arc::clone(&manager),
                ring_view.clone(),
            ),
            spawn_lifecycle_loop(
                shutdown_tx.subscribe(),
                Arc::clone(&manager),
                metrics.clone(),
                clock.clone(),
            ),
            spawn_load_loop(
                shutdown_tx.subscribe(),
                Arc::clone(&manager),
                LoadReporter::new(
                    config.node_id.clone(),
                    incarnation,
                    LoadStore::new(store.arc()),
                    LOAD_REPORT_INTERVAL_MS,
                ),
                clock.clone(),
            ),
        ];
        if config.controller {
            let hook = BalancerAdapter::new(
                store.arc(),
                clock.clone(),
                metrics.clone(),
                balancer_metrics.clone(),
            )?;
            tasks.push(spawn_controller_loop(
                shutdown_tx.subscribe(),
                store.clone(),
                clock.clone(),
                config.node_id.clone(),
                config.bind.to_string(),
                incarnation,
                hook,
            ));
        }

        Ok(Self {
            config,
            store,
            ring: ring_view,
            manager,
            metrics,
            balancer_metrics,
            leases,
            clock,
            incarnation,
            shutdown_tx,
            tasks,
            shutdown: false,
        })
    }

    /// Active configuration.
    pub fn config(&self) -> &Config {
        &self.config
    }

    /// HTTP bind address.
    pub fn bind(&self) -> std::net::SocketAddr {
        self.config.bind
    }

    /// Shared object-store handle.
    pub fn store(&self) -> &SharedStore {
        &self.store
    }

    /// Shard lifecycle manager.
    pub fn manager(&self) -> &Arc<ShardManager<SharedStore>> {
        &self.manager
    }

    /// Ring snapshot used by ingest and query.
    pub fn ring(&self) -> &SharedRing {
        &self.ring
    }

    /// Prometheus metric set.
    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }

    /// Balancer move counters appended to `GET /metrics`.
    pub fn balancer_metrics(&self) -> &BalancerMetrics {
        &self.balancer_metrics
    }

    /// Lease store (useful for tests and diagnostics).
    pub fn leases(&self) -> &LeaseStore {
        &self.leases
    }

    /// Writer incarnation chosen for this process.
    pub fn incarnation(&self) -> Incarnation {
        self.incarnation
    }

    /// True after [`RunningNode::shutdown`] completed.
    pub fn is_shutdown(&self) -> bool {
        self.shutdown
    }

    /// Build the HTTP application for this node.
    pub fn router(&self) -> axum::Router {
        crate::http::router(crate::http::HttpState::new(
            self.config.node_id.clone(),
            self.config.view.clone(),
            self.ring.clone(),
            Arc::clone(&self.manager),
            self.metrics.clone(),
            self.balancer_metrics.clone(),
        ))
    }

    /// Gracefully stop: signal the loops, flush, snapshot/release shards, then
    /// remove the node lease. Safe to call more than once.
    pub async fn shutdown(&mut self) -> Result<(), DaemonError> {
        if self.shutdown {
            return Ok(());
        }
        self.shutdown = true;

        let _ = self.shutdown_tx.send(true);
        for task in self.tasks.drain(..) {
            if let Err(error) = task.await {
                tracing::warn!(%error, "background task stopped with an error");
            }
        }

        let now = self.clock.monotonic_millis();
        if let Err(error) = self.manager.tick(now).await {
            tracing::warn!(%error, "final upload flush failed; continuing shutdown");
        }

        let release = release_ring(&self.ring.get(), &self.config.node_id);
        if let Err(error) = self.manager.apply_ring(&release).await {
            tracing::warn!(%error, "shard release during shutdown was incomplete");
        }

        match self.leases.read(&self.config.node_id).await {
            Ok(Some(lease)) if lease.incarnation == self.incarnation => {
                if let Err(error) = self.store.delete(&lease_key(&self.config.node_id)).await {
                    tracing::warn!(%error, "could not remove node lease during shutdown");
                }
            }
            Ok(Some(lease)) => {
                tracing::warn!(
                    stored = lease.incarnation.0,
                    ours = self.incarnation.0,
                    "not removing a lease owned by another incarnation"
                );
            }
            Ok(None) => {}
            Err(error) => {
                tracing::warn!(%error, "could not read node lease during shutdown");
            }
        }

        Ok(())
    }
}

async fn load_or_init_ring(
    ring_store: &RingStore,
    config: &Config,
    incarnation: Incarnation,
) -> Result<RingDocument, DaemonError> {
    match ring_store.load().await? {
        Some(loaded) => {
            if loaded.document.shard_count != config.shard_count {
                return Err(DaemonError::ShardCountMismatch {
                    ring_shards: loaded.document.shard_count,
                    configured: config.shard_count,
                });
            }
            Ok(loaded.document)
        }
        None if config.init => {
            let mut document = RingDocument::new(config.shard_count);
            document.members.push(Member {
                id: config.node_id.clone(),
                address: config.bind.to_string(),
                weight: 1.0,
                state: MemberState::Active,
                incarnation,
            });
            match ring_store.create(document).await {
                Ok(loaded) => Ok(loaded.document),
                // Another process won the bootstrap race; use its ring.
                Err(aggbalancer_coord::CoordError::RingExists) => ring_store
                    .load()
                    .await?
                    .map(|loaded| loaded.document)
                    .ok_or(DaemonError::RingMissing),
                Err(error) => Err(error.into()),
            }
        }
        None => Err(DaemonError::RingMissing),
    }
}

async fn create_lease(
    leases: &LeaseStore,
    store: &SharedStore,
    config: &Config,
    incarnation: Incarnation,
) -> Result<Lease, DaemonError> {
    let node = &config.node_id;
    let address = config.bind.to_string();

    match leases.create(node, address.clone(), incarnation).await {
        Ok(lease) => Ok(lease),
        Err(aggbalancer_coord::CoordError::LeaseExists(_)) => {
            let Some(existing) = leases.read(node).await? else {
                // The lease disappeared between create and read. One retry is
                // enough; a permanent race would surface as a typed error.
                return Ok(leases.create(node, address, incarnation).await?);
            };
            if existing.node != *node {
                return Err(DaemonError::LeaseHeld {
                    node: node.clone(),
                    stored: existing.incarnation.0,
                    attempted: incarnation.0,
                });
            }
            if existing.incarnation.0 > incarnation.0 {
                return Err(DaemonError::LeaseHeld {
                    node: node.clone(),
                    stored: existing.incarnation.0,
                    attempted: incarnation.0,
                });
            }
            // A restarted single node may take over its own older lease. The
            // shard manifests fence writers independently, so this only affects
            // liveness reporting.
            store.delete(&lease_key(node)).await?;
            Ok(leases.create(node, address, incarnation).await?)
        }
        Err(error) => Err(error.into()),
    }
}

fn spawn_lease_loop(
    mut shutdown: watch::Receiver<bool>,
    leases: LeaseStore,
    node: NodeId,
    address: String,
    incarnation: Incarnation,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(HEARTBEAT_INTERVAL_MS));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await; // consume the immediate first tick
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    match leases.renew(&node, address.clone(), incarnation).await {
                        Ok(lease) => tracing::debug!(counter = lease.counter, "lease renewed"),
                        Err(error) => tracing::warn!(%error, "lease renewal failed"),
                    }
                }
                _ = shutdown.changed() => break,
            }
        }
    })
}

fn spawn_ring_loop(
    mut shutdown: watch::Receiver<bool>,
    store: SharedStore,
    manager: Arc<ShardManager<SharedStore>>,
    ring: SharedRing,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut watcher = RingWatcher::new(store.arc());
        let mut ticker = tokio::time::interval(Duration::from_millis(RING_POLL_INTERVAL_MS));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    match watcher.poll().await {
                        Ok(Some(document)) => {
                            ring.update(document.clone());
                            if let Err(error) = manager.apply_ring(&document).await {
                                tracing::warn!(%error, "ring update could not be applied");
                            }
                        }
                        Ok(None) => {}
                        Err(error) => tracing::warn!(%error, "ring poll failed"),
                    }
                }
                _ = shutdown.changed() => break,
            }
        }
    })
}

fn spawn_lifecycle_loop(
    mut shutdown: watch::Receiver<bool>,
    manager: Arc<ShardManager<SharedStore>>,
    metrics: Metrics,
    clock: Arc<dyn Clock>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(LIFECYCLE_TICK_MS));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    match manager.tick(clock.monotonic_millis()).await {
                        Ok(report) if report.flushed || report.snapshots > 0 || !report.fenced.is_empty() => {
                            tracing::debug!(
                                uploaded_objects = report.uploaded_objects,
                                snapshots = report.snapshots,
                                fenced = report.fenced.len(),
                                "lifecycle tick"
                            );
                        }
                        Ok(_) => {}
                        Err(error) => tracing::warn!(%error, "lifecycle tick failed"),
                    }
                    publish_shard_metrics(&metrics, &manager);
                }
                _ = shutdown.changed() => break,
            }
        }
    })
}

fn spawn_load_loop(
    mut shutdown: watch::Receiver<bool>,
    manager: Arc<ShardManager<SharedStore>>,
    mut reporter: LoadReporter,
    clock: Arc<dyn Clock>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(LOAD_REPORT_INTERVAL_MS));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    match reporter.report(&manager, clock.monotonic_millis()).await {
                        Ok(report) => tracing::debug!(
                            shards = report.shards.len(),
                            window_ms = report.window_ms,
                            "load report written"
                        ),
                        Err(error) => tracing::warn!(%error, "load report failed"),
                    }
                }
                _ = shutdown.changed() => break,
            }
        }
    })
}

fn spawn_controller_loop(
    mut shutdown: watch::Receiver<bool>,
    store: SharedStore,
    clock: Arc<dyn Clock>,
    node: NodeId,
    address: String,
    incarnation: Incarnation,
    hook: BalancerAdapter,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut controller =
            Controller::with_hook(store.arc(), clock, node, address, incarnation, hook);
        let mut ticker = tokio::time::interval(Duration::from_millis(CONTROLLER_INTERVAL_MS));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        loop {
            tokio::select! {
                _ = ticker.tick() => {
                    if let Err(error) = controller.tick().await {
                        tracing::warn!(%error, "controller reconcile failed");
                    }
                }
                _ = shutdown.changed() => {
                    if let Err(error) = controller.release().await {
                        tracing::warn!(%error, "controller lease release failed");
                    }
                    break;
                }
            }
        }
    })
}

fn publish_shard_metrics(metrics: &Metrics, manager: &ShardManager<SharedStore>) {
    let mut owned = 0u64;
    let mut recovering = 0u64;
    let mut released = 0u64;
    let mut sealed = 0u64;

    for (state, count) in manager.state_counts() {
        let count = count as u64;
        match state {
            ShardState::Starting | ShardState::Recovering => recovering += count,
            ShardState::Serving => owned += count,
            ShardState::Draining | ShardState::Stopped => released += count,
            ShardState::Fenced => sealed += count,
        }
    }

    metrics.set_shard_state(shard_state::OWNED, owned);
    metrics.set_shard_state(shard_state::RECOVERING, recovering);
    metrics.set_shard_state(shard_state::RELEASED, released);
    metrics.set_shard_state(shard_state::SEALED, sealed);
}

/// Build a local-only ring that no longer selects `node`.
///
/// The real ring in object storage is untouched. This document is only passed
/// to `ShardManager::apply_ring` during shutdown so the normal handover path
/// flushes, snapshots and releases every shard the node owns.
fn release_ring(current: &RingDocument, node: &NodeId) -> RingDocument {
    let mut ring = current.clone();
    ring.overrides.clear();
    ring.shard_pins.clear();
    ring.frozen_shards.clear();

    if let Some(member) = ring.member_mut(node) {
        member.state = MemberState::Draining;
    }

    let other_active = ring
        .members
        .iter()
        .any(|member| &member.id != node && member.state.is_candidate());
    if !other_active {
        ring.members.push(Member {
            id: NodeId::from("__aggbalancerd_shutdown__"),
            address: String::new(),
            weight: 1.0,
            state: MemberState::Active,
            incarnation: Incarnation(0),
        });
    }

    ring
}
