//! Object-store adapters for aggbalancer.
//!
//! The contract lives in [`aggbalancer_core::ObjectStore`]; this crate provides
//! the implementations used by the cluster and by tests:
//!
//! * [`MemoryStore`] — fast, deterministic, in-process storage.
//! * [`LocalStore`] — a directory-backed store that survives restarts.
//! * [`S3Store`] — a real S3/MinIO adapter, behind the non-default `s3`
//!   feature.
//! * [`FaultyStore`] — a reusable fault-injection wrapper driven by a seeded
//!   [`FaultPlan`].
//! * [`conformance`] — the shared suite every adapter must pass.
//!
//! Both [`MemoryStore`] and [`LocalStore`] return objects in lexicographic key
//! order from [`ObjectStore::list`]. The trait does not require an order, but
//! choosing one makes replay and tests deterministic.

pub mod conformance;
pub mod fault;
pub mod local;
pub mod memory;

mod util;

#[cfg(feature = "s3")]
pub mod s3;

pub use fault::{FaultPlan, FaultyStore, Operation};
pub use local::LocalStore;
pub use memory::MemoryStore;

#[cfg(feature = "s3")]
pub use s3::{S3Config, S3Store};
