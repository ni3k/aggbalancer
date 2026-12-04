//! Load reports and the load-aware shard balancer (issue #17).
//!
//! This crate implements section 9 of `docs/architecture.md` and the
//! `nodes/<node>/load` object described in `docs/bucket-layout.md`:
//!
//! * [`LoadStore`] reads, writes and lists per-node load reports, with optional
//!   deterministic EWMA smoothing.
//! * [`Balancer`] compares each node's reported load against its weight and
//!   proposes shard overrides that move load from hot nodes to cold ones.
//!
//! The balancer never mutates the ring. A controller calls
//! [`Balancer::decide`] (or [`Balancer::decide_from_store`]), applies the
//! returned [`BalancerDecision::overrides`] through its normal ring
//! compare-and-swap, and then calls [`Balancer::record_applied`].
//!
//! ```no_run
//! use std::sync::Arc;
//! use aggbalancer_balancer::{Balancer, LoadStore};
//! use aggbalancer_core::{ObjectStore, RingDocument};
//!
//! # async fn example(
//! #     store: Arc<dyn ObjectStore>,
//! #     ring: RingDocument,
//! #     now_monotonic_ms: u64,
//! # ) -> Result<(), aggbalancer_balancer::BalancerError> {
//! let loads = LoadStore::new(store);
//! let mut balancer = Balancer::new();
//! let decision = balancer.decide_from_store(&ring, &loads, now_monotonic_ms).await?;
//! if !decision.is_empty() {
//!     // Apply `decision.overrides` with the caller's ring CAS here.
//!     // On success:
//!     balancer.record_applied(&decision);
//! }
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]

pub mod balance;
pub mod error;
pub mod load;

pub use balance::{
    Balancer, BalancerCounters, BalancerDecision, BalancerSettings, MINUTE_MS, Move, MoveRecord,
};
pub use error::BalancerError;
pub use load::{
    DEFAULT_EWMA_ALPHA, LOAD_PREFIX, LOAD_SUFFIX, LoadMetric, LoadReport, LoadReportListing,
    LoadStore, ShardLoad, SkippedLoadReport, load_key,
};
