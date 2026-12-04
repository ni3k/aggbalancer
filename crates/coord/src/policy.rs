//! Controller policy on top of the coordination primitives.
//!
//! One node acquires `cluster/controller` and, while it holds the lease,
//! reconciles cluster membership:
//!
//! 1. Re-read the controller lease and renew it with compare-and-swap before
//!    every ring mutation. If the stored node or incarnation differs, or the
//!    renewal fails, the controller stops mutating immediately.
//! 2. Poll every ring member's `nodes/<node>/lease`, feeding the observer's
//!    monotonic clock into a [`StalenessTracker`].
//! 3. Mark stale members [`MemberState::Dead`], then remove them once a
//!    configurable grace has elapsed (immediately when the grace is zero).
//! 4. Call an injected [`BalancerHook`] on every reconcile. The hook's
//!    change is applied through the same ring compare-and-swap.
//!
//! Shard serving is deliberately out of scope here: the controller never reads
//! or writes shard manifests and never blocks a shard owner. A cluster with no
//! controller keeps serving from its last ring document.

use std::collections::{BTreeMap, HashSet};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use aggbalancer_core::{
    Clock, Epoch, Incarnation, MemberState, NodeId, ObjectStore, RingDocument, ShardId,
};
use async_trait::async_trait;

use crate::controller::{ControllerLease, ControllerLeaseStore};
use crate::error::{CoordError, Result};
use crate::lease::LeaseStore;
use crate::ring_store::RingStore;
use crate::staleness::{STALE_AFTER_MS, StalenessTracker};

/// Default interval used by [`Controller::run`].
pub const DEFAULT_RECONCILE_INTERVAL_MS: u64 = 1_000;

/// Default delay between marking a member dead and removing it from the ring.
///
/// Zero means the member is removed in the same reconcile pass, after the
/// separate `Dead` ring update has been committed.
pub const DEFAULT_DEAD_GRACE_MS: u64 = 0;

/// Policy knobs for a [`Controller`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControllerConfig {
    /// No lease counter change for this long makes a node stale. This timeout
    /// is used for both the controller lease and member leases.
    pub stale_after_ms: u64,
    /// How long a member stays `Dead` in the ring before removal.
    pub dead_grace_ms: u64,
    /// Sleep between [`Controller::tick`] calls in [`Controller::run`].
    pub reconcile_interval_ms: u64,
}

impl Default for ControllerConfig {
    fn default() -> Self {
        Self {
            stale_after_ms: STALE_AFTER_MS,
            dead_grace_ms: DEFAULT_DEAD_GRACE_MS,
            reconcile_interval_ms: DEFAULT_RECONCILE_INTERVAL_MS,
        }
    }
}

impl ControllerConfig {
    /// Sets the staleness timeout, in monotonic milliseconds.
    #[must_use]
    pub fn with_stale_after_ms(mut self, stale_after_ms: u64) -> Self {
        self.stale_after_ms = stale_after_ms;
        self
    }

    /// Sets the dead-member grace period, in monotonic milliseconds.
    #[must_use]
    pub fn with_dead_grace_ms(mut self, dead_grace_ms: u64) -> Self {
        self.dead_grace_ms = dead_grace_ms;
        self
    }

    /// Sets the reconcile interval used by [`Controller::run`].
    #[must_use]
    pub fn with_reconcile_interval_ms(mut self, reconcile_interval_ms: u64) -> Self {
        self.reconcile_interval_ms = reconcile_interval_ms;
        self
    }
}

/// Metrics-ready controller state.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ControllerStatus {
    /// Whether this controller believes it currently holds the lease.
    pub is_leader: bool,
    /// Monotonic time of the most recent reconcile tick.
    pub last_reconcile_ms: u64,
    /// Total members this controller instance removed from the ring.
    pub removed_nodes: u64,
    /// Total failed controller-lease confirmations or renewals.
    pub lease_renew_failures: u64,
}

/// Membership context passed to a [`BalancerHook`] after a change.
#[derive(Clone, Debug, PartialEq)]
pub struct BalancerContext {
    /// Ring document as it stands after this reconcile's membership updates.
    pub ring: RingDocument,
    /// Members marked dead during this reconcile.
    pub marked_dead: Vec<NodeId>,
    /// Members removed during this reconcile.
    pub removed: Vec<NodeId>,
}

/// A change proposed by a [`BalancerHook`].
#[derive(Clone, Debug, PartialEq)]
pub enum BalancerChange {
    /// Merge these shard overrides into the latest ring document.
    Overrides(BTreeMap<ShardId, NodeId>),
    /// Replace the ring body with `document`.
    ///
    /// `document.version` must equal the version the hook was given; otherwise
    /// the controller refuses the change rather than overwriting a concurrent
    /// operator update. The version is still incremented by the controller's
    /// compare-and-swap.
    Ring(RingDocument),
}

impl BalancerChange {
    /// Convenience constructor for an override-only change.
    #[must_use]
    pub fn overrides(overrides: BTreeMap<ShardId, NodeId>) -> Self {
        Self::Overrides(overrides)
    }

    /// Convenience constructor for a full-document change.
    #[must_use]
    pub fn ring(document: RingDocument) -> Self {
        Self::Ring(document)
    }
}

impl From<BTreeMap<ShardId, NodeId>> for BalancerChange {
    fn from(overrides: BTreeMap<ShardId, NodeId>) -> Self {
        Self::Overrides(overrides)
    }
}

impl From<RingDocument> for BalancerChange {
    fn from(document: RingDocument) -> Self {
        Self::Ring(document)
    }
}

/// Injected balancer seam. Issue #17 provides the real implementation.
#[async_trait]
pub trait BalancerHook: Send + Sync {
    /// Called after this reconcile mutated membership. Returning `Ok(None)`
    /// leaves the ring untouched.
    async fn balance(&self, context: BalancerContext) -> Result<Option<BalancerChange>>;
}

/// The default hook: never changes the ring.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoopBalancer;

#[async_trait]
impl BalancerHook for NoopBalancer {
    async fn balance(&self, _context: BalancerContext) -> Result<Option<BalancerChange>> {
        Ok(None)
    }
}

#[async_trait]
impl<T: BalancerHook + ?Sized> BalancerHook for Arc<T> {
    async fn balance(&self, context: BalancerContext) -> Result<Option<BalancerChange>> {
        (**self).balance(context).await
    }
}

/// Acquires the controller lease and reconciles cluster membership.
///
/// The controller owns no shard state. It only writes `cluster/ring` and reads
/// `cluster/controller` and `nodes/<node>/lease`.
pub struct Controller {
    node: NodeId,
    address: String,
    incarnation: Incarnation,
    controllers: ControllerLeaseStore,
    leases: LeaseStore,
    ring: RingStore,
    clock: Arc<dyn Clock>,
    config: ControllerConfig,
    hook: Arc<dyn BalancerHook>,
    tracker: StalenessTracker,
    lease: Option<ControllerLease>,
    /// Monotonic time at which each dead member was first seen as dead.
    dead_since: BTreeMap<NodeId, u64>,
    status: ControllerStatus,
}

impl Controller {
    /// Creates a controller with the default policy and a no-op balancer.
    #[must_use]
    pub fn new(
        store: Arc<dyn ObjectStore>,
        clock: Arc<dyn Clock>,
        node: NodeId,
        address: impl Into<String>,
        incarnation: Incarnation,
    ) -> Self {
        Self::with_options(
            store,
            clock,
            node,
            address,
            incarnation,
            ControllerConfig::default(),
            Arc::new(NoopBalancer),
        )
    }

    /// Creates a controller with an explicit policy and a no-op balancer.
    #[must_use]
    pub fn with_config(
        store: Arc<dyn ObjectStore>,
        clock: Arc<dyn Clock>,
        node: NodeId,
        address: impl Into<String>,
        incarnation: Incarnation,
        config: ControllerConfig,
    ) -> Self {
        Self::with_options(
            store,
            clock,
            node,
            address,
            incarnation,
            config,
            Arc::new(NoopBalancer),
        )
    }

    /// Creates a controller with the default policy and an injected balancer.
    #[must_use]
    pub fn with_hook<H>(
        store: Arc<dyn ObjectStore>,
        clock: Arc<dyn Clock>,
        node: NodeId,
        address: impl Into<String>,
        incarnation: Incarnation,
        hook: H,
    ) -> Self
    where
        H: BalancerHook + 'static,
    {
        Self::with_options(
            store,
            clock,
            node,
            address,
            incarnation,
            ControllerConfig::default(),
            Arc::new(hook),
        )
    }

    /// Creates a controller with an explicit policy and an injected balancer.
    #[must_use]
    pub fn with_options(
        store: Arc<dyn ObjectStore>,
        clock: Arc<dyn Clock>,
        node: NodeId,
        address: impl Into<String>,
        incarnation: Incarnation,
        config: ControllerConfig,
        hook: Arc<dyn BalancerHook>,
    ) -> Self {
        let controllers =
            ControllerLeaseStore::with_timeout(store.clone(), clock.clone(), config.stale_after_ms);
        let leases = LeaseStore::new(store.clone(), clock.clone());
        let ring = RingStore::new(store);
        let tracker = StalenessTracker::with_timeout(config.stale_after_ms);
        Self {
            node,
            address: address.into(),
            incarnation,
            controllers,
            leases,
            ring,
            clock,
            config,
            hook,
            tracker,
            lease: None,
            dead_since: BTreeMap::new(),
            status: ControllerStatus::default(),
        }
    }

    /// This controller's node id.
    #[must_use]
    pub fn node(&self) -> &NodeId {
        &self.node
    }

    /// This controller's incarnation.
    #[must_use]
    pub fn incarnation(&self) -> Incarnation {
        self.incarnation
    }

    /// Policy in use.
    #[must_use]
    pub fn config(&self) -> &ControllerConfig {
        &self.config
    }

    /// Snapshot of metrics-ready state.
    #[must_use]
    pub fn status(&self) -> ControllerStatus {
        self.status.clone()
    }

    /// Whether the last reconcile confirmed this controller still owns the
    /// lease. This is a local belief, not a cross-machine fact.
    #[must_use]
    pub fn is_leader(&self) -> bool {
        self.status.is_leader
    }

    /// Monotonic time of the last reconcile tick.
    #[must_use]
    pub fn last_reconcile_ms(&self) -> u64 {
        self.status.last_reconcile_ms
    }

    /// Number of members this controller instance has removed.
    #[must_use]
    pub fn removed_nodes(&self) -> u64 {
        self.status.removed_nodes
    }

    /// Number of failed controller-lease confirmations or renewals.
    #[must_use]
    pub fn lease_renew_failures(&self) -> u64 {
        self.status.lease_renew_failures
    }

    /// One reconcile pass.
    ///
    /// Safe to call repeatedly. A non-leader only polls the controller lease and
    /// tries to acquire it; it never mutates the ring.
    pub async fn tick(&mut self) -> Result<ControllerStatus> {
        self.status.last_reconcile_ms = self.clock.monotonic_millis();
        self.status.is_leader = false;

        if self.lease.is_some() {
            if !self.confirm_leadership().await {
                self.status.last_reconcile_ms = self.clock.monotonic_millis();
                return Ok(self.status());
            }
        } else if !self.try_acquire().await? {
            self.status.last_reconcile_ms = self.clock.monotonic_millis();
            return Ok(self.status());
        }

        self.status.is_leader = true;

        let Some(mut loaded) = self.ring.load().await? else {
            self.status.last_reconcile_ms = self.clock.monotonic_millis();
            return Ok(self.status());
        };

        // Poll member leases. Missing leases cannot be judged: the staleness
        // tracker only starts its timer on the first observation it is given.
        let now = self.clock.monotonic_millis();
        for member in &loaded.document.members {
            if member.state == MemberState::Dead {
                continue;
            }
            match self.leases.read(&member.id).await {
                Ok(Some(lease)) => {
                    self.tracker.observe(&lease, now);
                }
                Ok(None) => {}
                // A malformed lease must not panic or kill the whole reconcile.
                // Treat it as unknown and leave membership unchanged.
                Err(CoordError::Malformed { .. }) => {}
                Err(error) => return Err(error),
            }
        }

        let stale: HashSet<NodeId> = self.tracker.stale_nodes(now).into_iter().collect();
        let mut marked_dead = Vec::new();
        let mut removed = Vec::new();

        // Phase 1: mark stale members Dead. Draining is an operator state; an
        // alive draining member is left untouched. A stale draining member is
        // still promoted to Dead because it can no longer serve.
        let to_mark: Vec<NodeId> = loaded
            .document
            .members
            .iter()
            .filter(|member| member.state != MemberState::Dead && stale.contains(&member.id))
            .map(|member| member.id.clone())
            .collect();

        for id in to_mark {
            let target = id.clone();
            let updated = self
                .update_ring(move |current| {
                    let mut next = current.clone();
                    next.version = Epoch(
                        current
                            .version
                            .0
                            .checked_add(1)
                            .ok_or(CoordError::RingVersionOverflow)?,
                    );
                    if let Some(member) = next.member_mut(&target) {
                        member.state = MemberState::Dead;
                    }
                    Ok(next)
                })
                .await?;
            let Some(document) = updated else {
                self.status.last_reconcile_ms = self.clock.monotonic_millis();
                return Ok(self.status());
            };
            loaded.document = document;
            self.dead_since.entry(id.clone()).or_insert(now);
            marked_dead.push(id);
        }

        // Phase 2: remove members whose Dead state has outlived the grace.
        // A dead member that predates this controller gets a fresh grace timer
        // instead of being removed without having been observed as dead.
        let now = self.clock.monotonic_millis();
        let mut due = Vec::new();
        for member in &loaded.document.members {
            if member.state != MemberState::Dead {
                continue;
            }
            let since = *self.dead_since.entry(member.id.clone()).or_insert(now);
            if now.saturating_sub(since) >= self.config.dead_grace_ms {
                due.push(member.id.clone());
            }
        }

        for id in due {
            let target = id.clone();
            let updated = self
                .update_ring(move |current| {
                    let mut next = current.clone();
                    next.version = Epoch(
                        current
                            .version
                            .0
                            .checked_add(1)
                            .ok_or(CoordError::RingVersionOverflow)?,
                    );
                    next.members.retain(|member| member.id != target);
                    Ok(next)
                })
                .await?;
            let Some(document) = updated else {
                self.status.last_reconcile_ms = self.clock.monotonic_millis();
                return Ok(self.status());
            };
            loaded.document = document;
            self.dead_since.remove(&id);
            self.tracker.forget(&id);
            self.status.removed_nodes = self.status.removed_nodes.saturating_add(1);
            removed.push(id);
        }

        // Invoke the balancer exactly once per reconcile, not only when
        // membership changes: load-driven moves and desired_nodes need a
        // periodic trigger. The hook is expected to return None when there is
        // nothing to do, so this does not churn the ring. Its change is a
        // normal ring compare-and-swap.
        let context = BalancerContext {
            ring: loaded.document.clone(),
            marked_dead,
            removed,
        };
        if let Some(change) = self.hook.balance(context).await? {
            let updated = self.apply_balancer_change(change).await?;
            if let Some(document) = updated {
                loaded.document = document;
            } else {
                self.status.last_reconcile_ms = self.clock.monotonic_millis();
                return Ok(self.status());
            }
        }

        self.status.last_reconcile_ms = self.clock.monotonic_millis();
        Ok(self.status())
    }

    /// Alias for [`tick`](Self::tick).
    pub async fn reconcile(&mut self) -> Result<ControllerStatus> {
        self.tick().await
    }

    /// Runs reconcile passes forever at the configured interval.
    ///
    /// The interval is only a scheduling delay; staleness is still decided from
    /// the injected monotonic clock and lease counters.
    pub async fn run(&mut self) -> Result<()> {
        let interval = Duration::from_millis(self.config.reconcile_interval_ms.max(1));
        loop {
            self.tick().await?;
            tokio::time::sleep(interval).await;
        }
    }

    /// Releases the controller lease as a courtesy.
    pub async fn release(mut self) -> Result<()> {
        self.status.is_leader = false;
        if let Some(lease) = self.lease.take() {
            lease.release().await?;
        }
        Ok(())
    }

    /// Polls the controller lease, confirms it still names this node and
    /// incarnation, then renews with compare-and-swap.
    async fn confirm_leadership(&mut self) -> bool {
        if self.lease.is_none() {
            return false;
        }

        match self.controllers.read().await {
            Ok(Some(current))
                if current.node == self.node && current.incarnation == self.incarnation => {}
            Ok(_) => {
                self.note_renew_failure();
                self.lease = None;
                return false;
            }
            Err(_) => {
                self.note_renew_failure();
                self.lease = None;
                return false;
            }
        }

        let Some(lease) = self.lease.as_mut() else {
            return false;
        };
        if lease.renew().await.is_err() {
            self.note_renew_failure();
            self.lease = None;
            return false;
        }
        true
    }

    /// Tries to become leader. Returns `Ok(false)` when another live controller
    /// holds the lease or the acquisition raced and lost.
    async fn try_acquire(&mut self) -> Result<bool> {
        // Establish an observation baseline before asking to take over. Without
        // it a candidate cannot distinguish a live incumbent from a stale one.
        self.controllers.poll().await?;

        let mut lease = match self
            .controllers
            .acquire(&self.node, self.address.clone(), self.incarnation)
            .await
        {
            Ok(lease) => lease,
            Err(CoordError::ControllerHeld { .. } | CoordError::ControllerContention { .. }) => {
                return Ok(false);
            }
            Err(error) => return Err(error),
        };

        // Post-acquire verification required for the best-effort takeover in
        // `ControllerLeaseStore`: re-read the object, confirm identity, and
        // renew with CAS before this controller is allowed to mutate anything.
        match self.controllers.read().await {
            Ok(Some(current))
                if current.node == self.node && current.incarnation == self.incarnation => {}
            Ok(_) => {
                self.note_renew_failure();
                // A best-effort release keeps a failed acquisition from making
                // the next candidate wait for the full staleness timeout. It
                // cannot delete another holder's lease.
                let _ = lease.release().await;
                return Ok(false);
            }
            Err(_) => {
                self.note_renew_failure();
                let _ = lease.release().await;
                return Ok(false);
            }
        }

        if lease.renew().await.is_err() {
            self.note_renew_failure();
            let _ = lease.release().await;
            return Ok(false);
        }

        self.lease = Some(lease);
        self.status.is_leader = true;
        Ok(true)
    }

    /// Confirms leadership immediately before one ring mutation.
    ///
    /// Returns whether the mutation may proceed. A false result means the lease
    /// was lost, expired, fenced or could not be confirmed; the caller must stop
    /// mutating immediately.
    async fn prepare_mutation(&mut self) -> bool {
        if self.confirm_leadership().await {
            return true;
        }
        self.status.is_leader = false;
        false
    }

    /// Runs one ring compare-and-swap after confirming the controller lease.
    ///
    /// `Ok(None)` means leadership was lost; nothing was written.
    async fn update_ring<F>(&mut self, transform: F) -> Result<Option<RingDocument>>
    where
        F: FnMut(&RingDocument) -> Result<RingDocument> + Send,
    {
        if !self.prepare_mutation().await {
            return Ok(None);
        }
        self.ring.update(transform).await.map(Some)
    }

    /// Applies a balancer decision through the ring CAS.
    async fn apply_balancer_change(
        &mut self,
        change: BalancerChange,
    ) -> Result<Option<RingDocument>> {
        match change {
            BalancerChange::Overrides(overrides) => {
                self.update_ring(move |current| {
                    let mut next = current.clone();
                    next.version = Epoch(
                        current
                            .version
                            .0
                            .checked_add(1)
                            .ok_or(CoordError::RingVersionOverflow)?,
                    );
                    for (shard, node) in &overrides {
                        next.overrides.insert(*shard, node.clone());
                    }
                    Ok(next)
                })
                .await
            }
            BalancerChange::Ring(document) => {
                self.update_ring(move |current| {
                    if document.shard_count != current.shard_count {
                        return Err(CoordError::InvalidRing(format!(
                            "balancer changed shard_count from {} to {}",
                            current.shard_count, document.shard_count
                        )));
                    }
                    if document.version != current.version {
                        return Err(CoordError::InvalidRing(format!(
                            "balancer document version {} does not match current {}",
                            document.version.0, current.version.0
                        )));
                    }
                    let mut next = document.clone();
                    next.version = Epoch(
                        current
                            .version
                            .0
                            .checked_add(1)
                            .ok_or(CoordError::RingVersionOverflow)?,
                    );
                    Ok(next)
                })
                .await
            }
        }
    }

    fn note_renew_failure(&mut self) {
        self.status.lease_renew_failures = self.status.lease_renew_failures.saturating_add(1);
    }
}

impl fmt::Debug for Controller {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Controller")
            .field("node", &self.node)
            .field("incarnation", &self.incarnation)
            .field("is_leader", &self.status.is_leader)
            .field("last_reconcile_ms", &self.status.last_reconcile_ms)
            .field("removed_nodes", &self.status.removed_nodes)
            .field("lease_renew_failures", &self.status.lease_renew_failures)
            .finish_non_exhaustive()
    }
}

/// Alias for callers that prefer to name the reconcile loop explicitly.
pub type ControllerLoop = Controller;
