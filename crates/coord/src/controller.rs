//! Controller lease primitives at `cluster/controller`.
//!
//! This module implements the lease itself. Controller *policy* — removing dead
//! nodes from the ring and running the balancer — lives in [`crate::policy`] and
//! is built on these primitives.
//!
//! The lease has the same body shape as a node lease. Acquisition writes with
//! `put_if_absent`; an incumbent renews with `put_if_match` only while its own
//! monotonic clock says the lease is still fresh. A candidate that has observed
//! the incumbent's counter unchanged for [`STALE_AFTER_MS`] may take the lease
//! over (best-effort delete followed by another `put_if_absent`). Fencing on both
//! node and incarnation makes an old holder's renewal fail as soon as a new
//! holder writes.

use std::fmt;
use std::sync::Arc;

use aggbalancer_core::{Clock, Incarnation, NodeId, ObjectStore, PutOutcome};
use tokio::sync::Mutex;

use crate::error::{CoordError, Result};
use crate::lease::{Lease, decode_lease, ensure_fence};
use crate::staleness::{Liveness, STALE_AFTER_MS, StalenessTracker};

/// Key of the controller lease.
pub const CONTROLLER_KEY: &str = "cluster/controller";

/// Maximum read/acquire attempts, including stale-takeover races.
pub const MAX_CONTROLLER_ACQUIRE_ATTEMPTS: u32 = 8;

/// Maximum compare-and-swap attempts for one controller renewal.
pub const MAX_CONTROLLER_CAS_ATTEMPTS: u32 = 8;

/// Creates, observes and acquires the controller lease.
///
/// The store keeps a [`StalenessTracker`] for the lease it observes. A candidate
/// should call [`poll`](Self::poll) periodically (or simply retry `acquire`) so
/// that it has a baseline before it can declare the incumbent stale.
pub struct ControllerLeaseStore {
    store: Arc<dyn ObjectStore>,
    clock: Arc<dyn Clock>,
    timeout_ms: u64,
    tracker: Mutex<StalenessTracker>,
}

impl ControllerLeaseStore {
    /// Uses the production staleness timeout.
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, clock: Arc<dyn Clock>) -> Self {
        Self::with_timeout(store, clock, STALE_AFTER_MS)
    }

    /// Uses a custom staleness timeout (for tests and simulation).
    #[must_use]
    pub fn with_timeout(
        store: Arc<dyn ObjectStore>,
        clock: Arc<dyn Clock>,
        timeout_ms: u64,
    ) -> Self {
        Self {
            store,
            clock,
            timeout_ms,
            tracker: Mutex::new(StalenessTracker::with_timeout(timeout_ms)),
        }
    }

    #[must_use]
    pub fn timeout_ms(&self) -> u64 {
        self.timeout_ms
    }

    /// Reads the current controller lease without changing the observation
    /// state.
    pub async fn read(&self) -> Result<Option<Lease>> {
        let Some(object) = self.store.get(CONTROLLER_KEY).await? else {
            return Ok(None);
        };
        decode_lease(CONTROLLER_KEY, &object.data).map(Some)
    }

    /// Reads the controller lease and records it in this observer's staleness
    /// tracker.
    ///
    /// This is how a non-holder builds the observation baseline needed to
    /// declare the incumbent stale later. It does not attempt to acquire.
    pub async fn poll(&self) -> Result<Option<Lease>> {
        let Some(object) = self.store.get(CONTROLLER_KEY).await? else {
            return Ok(None);
        };
        let lease = decode_lease(CONTROLLER_KEY, &object.data)?;
        let now = self.clock.monotonic_millis();
        self.observe(&lease, now).await;
        Ok(Some(lease))
    }

    /// Acquires the controller lease with `put_if_absent`.
    ///
    /// If the key exists and this observer considers the stored lease alive,
    /// returns [`CoordError::ControllerHeld`]. If it considers it stale, the
    /// stale body is removed and acquisition is retried. If another candidate
    /// wins the subsequent `put_if_absent`, this method can retry or report
    /// contention.
    pub async fn acquire(
        &self,
        node: &NodeId,
        address: impl Into<String>,
        incarnation: Incarnation,
    ) -> Result<ControllerLease> {
        let address = address.into();
        for _ in 0..MAX_CONTROLLER_ACQUIRE_ATTEMPTS {
            let now = self.clock.monotonic_millis();
            let Some(object) = self.store.get(CONTROLLER_KEY).await? else {
                let lease = Lease {
                    node: node.clone(),
                    address: address.clone(),
                    incarnation,
                    counter: 1,
                    written_at_ms: self.clock.wall_millis(),
                };
                let body = serde_json::to_vec(&lease)?;
                match self.store.put_if_absent(CONTROLLER_KEY, body).await? {
                    PutOutcome::Stored(meta) => {
                        return Ok(ControllerLease {
                            store: Arc::clone(&self.store),
                            clock: Arc::clone(&self.clock),
                            timeout_ms: self.timeout_ms,
                            lease,
                            etag: meta.etag,
                            last_confirmed_ms: self.clock.monotonic_millis(),
                        });
                    }
                    PutOutcome::PreconditionFailed => continue,
                }
            };

            let current = decode_lease(CONTROLLER_KEY, &object.data)?;
            if self.observe(&current, now).await == Liveness::Alive {
                return Err(CoordError::ControllerHeld {
                    node: current.node,
                    incarnation: current.incarnation,
                });
            }

            // Confirm the same stale body is still current, then remove it. The
            // object-store trait has no conditional delete, so this is best
            // effort; the subsequent put_if_absent still elects one winner.
            match self.store.get(CONTROLLER_KEY).await? {
                Some(again) if again.meta.etag == object.meta.etag => {
                    self.store.delete(CONTROLLER_KEY).await?;
                }
                _ => {}
            }
        }
        Err(CoordError::ControllerContention {
            attempts: MAX_CONTROLLER_ACQUIRE_ATTEMPTS,
        })
    }

    async fn observe(&self, lease: &Lease, now_monotonic_ms: u64) -> Liveness {
        self.tracker.lock().await.observe(lease, now_monotonic_ms)
    }
}

/// A held controller lease.
///
/// The handle owns the local confirmation time used to self-fence renewal. It is
/// deliberately not `Clone`: two owners of one handle would race each other.
pub struct ControllerLease {
    store: Arc<dyn ObjectStore>,
    clock: Arc<dyn Clock>,
    timeout_ms: u64,
    lease: Lease,
    etag: String,
    last_confirmed_ms: u64,
}

impl ControllerLease {
    /// The last successfully written lease body.
    #[must_use]
    pub fn lease(&self) -> &Lease {
        &self.lease
    }

    /// Whether this handle's local monotonic clock says the lease is stale.
    #[must_use]
    pub fn is_locally_stale(&self) -> bool {
        self.clock
            .monotonic_millis()
            .saturating_sub(self.last_confirmed_ms)
            >= self.timeout_ms
    }

    /// Renews with `put_if_match`, raising the counter by one.
    ///
    /// The local monotonic clock is checked first: once the handle has gone
    /// [`STALE_AFTER_MS`] without confirmation, renewal is refused with
    /// [`CoordError::ControllerExpired`] and nothing is written. The stored body
    /// is also checked; a different node or incarnation yields
    /// [`CoordError::Fenced`].
    pub async fn renew(&mut self) -> Result<()> {
        let now = self.clock.monotonic_millis();
        if now.saturating_sub(self.last_confirmed_ms) >= self.timeout_ms {
            return Err(CoordError::ControllerExpired);
        }

        for _ in 0..MAX_CONTROLLER_CAS_ATTEMPTS {
            let Some(object) = self.store.get(CONTROLLER_KEY).await? else {
                return Err(CoordError::ControllerExpired);
            };
            let current = decode_lease(CONTROLLER_KEY, &object.data)?;
            ensure_fence(&current, &self.lease.node, self.lease.incarnation)?;

            let mut next = current;
            next.address = self.lease.address.clone();
            next.counter = next.counter.saturating_add(1);
            next.written_at_ms = self.clock.wall_millis();
            let body = serde_json::to_vec(&next)?;
            match self
                .store
                .put_if_match(CONTROLLER_KEY, body, &object.meta.etag)
                .await?
            {
                PutOutcome::Stored(meta) => {
                    self.lease = next;
                    self.etag = meta.etag;
                    self.last_confirmed_ms = self.clock.monotonic_millis();
                    return Ok(());
                }
                PutOutcome::PreconditionFailed => continue,
            }
        }
        Err(CoordError::ControllerContention {
            attempts: MAX_CONTROLLER_CAS_ATTEMPTS,
        })
    }

    /// Releases the lease (best effort).
    ///
    /// The object is removed only if it still carries this handle's node,
    /// incarnation and etag, so a handle that was already taken over does not
    /// delete the new holder's lease. Because the trait has no conditional
    /// delete, a takeover that lands between this read and the delete can still
    /// race; callers should treat release as a courtesy, not a fencing event.
    pub async fn release(self) -> Result<()> {
        let Some(object) = self.store.get(CONTROLLER_KEY).await? else {
            return Ok(());
        };
        let Ok(current) = decode_lease(CONTROLLER_KEY, &object.data) else {
            // Best effort: do not turn release into a hard failure.
            return Ok(());
        };
        if current.node == self.lease.node
            && current.incarnation == self.lease.incarnation
            && object.meta.etag == self.etag
        {
            self.store.delete(CONTROLLER_KEY).await?;
        }
        Ok(())
    }
}

impl fmt::Debug for ControllerLease {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ControllerLease")
            .field("lease", &self.lease)
            .field("etag", &self.etag)
            .field("last_confirmed_ms", &self.last_confirmed_ms)
            .finish_non_exhaustive()
    }
}

// Controller policy lives in [`crate::policy`]; re-export it here so callers
// that only think about `controller` still find `Controller`.
pub use crate::policy::{
    BalancerChange, BalancerContext, BalancerHook, Controller, ControllerConfig, ControllerLoop,
    ControllerStatus, DEFAULT_DEAD_GRACE_MS, DEFAULT_RECONCILE_INTERVAL_MS, NoopBalancer,
};
