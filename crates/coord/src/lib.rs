//! Coordination primitives and controller policy for aggbalancer (issues #5
//! and #6).
//!
//! This crate implements the object-storage coordination layer described in
//! `docs/architecture.md` section 6 and `docs/bucket-layout.md`:
//!
//! * [`LeaseStore`] — node heartbeats at `nodes/<node>/lease`, fenced by
//!   incarnation.
//! * [`StalenessTracker`] — per-observer liveness from monotonic time and lease
//!   counter changes.
//! * [`RingStore`] — compare-and-swap updates and audit history for
//!   `cluster/ring`, plus rollback.
//! * [`RingWatcher`] — polling change detection for the ring.
//! * [`ControllerLeaseStore`] — the `cluster/controller` lease.
//! * [`Controller`] — controller policy: acquire the controller lease, poll
//!   member leases, remove dead members and invoke an injected balancer hook.
//!
//! No safety decision compares wall clocks across machines. `written_at_ms` is
//! informational; the only wall-clock use in this crate is stamping leases.

#![forbid(unsafe_code)]

pub mod controller;
pub mod error;
pub mod lease;
pub mod policy;
pub mod ring_store;
pub mod staleness;
pub mod watch;

pub use controller::{
    CONTROLLER_KEY, ControllerLease, ControllerLeaseStore, MAX_CONTROLLER_ACQUIRE_ATTEMPTS,
    MAX_CONTROLLER_CAS_ATTEMPTS,
};
pub use error::{CoordError, Fenced, Result};
pub use lease::{
    HEARTBEAT_INTERVAL_MS, Lease, LeaseStore, Leases, MAX_LEASE_CAS_ATTEMPTS, lease_key,
};
pub use policy::{
    BalancerChange, BalancerContext, BalancerHook, Controller, ControllerConfig, ControllerLoop,
    ControllerStatus, DEFAULT_DEAD_GRACE_MS, DEFAULT_RECONCILE_INTERVAL_MS, NoopBalancer,
};
pub use ring_store::{
    LoadedRing, MAX_RING_CAS_ATTEMPTS, RING_HISTORY_PREFIX, RING_KEY, RingStore, history_key,
};
pub use staleness::{DEFAULT_STALE_AFTER_MS, Liveness, STALE_AFTER_MS, StalenessTracker};
pub use watch::{RingWatch, RingWatcher};
