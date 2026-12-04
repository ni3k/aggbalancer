//! Snapshots and recovery (issue #10).
//!
//! A snapshot is the canonical aggregation state of one shard at a log
//! position, wrapped in the self-describing container documented in
//! [`container`] and committed by compare-and-swap on the shard manifest.
//!
//! The pieces are deliberately small:
//!
//! * [`Snapshot`] captures [`Engine::snapshot_state`], encodes/decodes the
//!   `AGGSNP1` container and restores state into an engine.
//! * [`SnapshotStore`] writes and reads immutable blobs at
//!   `shards/<shard>/snap/<epoch>-<n>`.
//! * [`SnapshotPolicy`] decides when a new snapshot is due.
//! * [`commit_snapshot`] is the fenced manifest compare-and-swap.
//! * [`recover`] reads a manifest and snapshot, optionally seals the previous
//!   owner's WAL, and replays only the shard's records after `covered_seq`
//!   under a bounded replay budget. [`recover_into`] is the convenience form
//!   that applies the snapshot and records to an engine.
//! * [`Gc`] performs bounded compaction: covered WAL objects, fenced-incarnation
//!   orphans and unreferenced snapshot blobs are removed; [`SnapshotForcer`]
//!   lets the shard lifecycle force an idle shard's snapshot so GC can finish.
//!
//! # Format note
//!
//! `docs/formats/snapshot.md` still describes an older, view/group/accumulator
//! container. This crate implements the container required by issue #10: the
//! engine's canonical `snapshot_state()` bytes, zstd-compressed, with the
//! shard/epoch/covered-sequence/watermark and a CRC32C of the *uncompressed*
//! state.
//!
//! # Determinism
//!
//! [`Engine::snapshot_state`] is already sorted and canonical, and zstd runs at
//! a fixed level, so equal state produces byte-identical blobs.
//!
//! # Safety
//!
//! Decoding validates magic, version, flags, length, decompressed size and
//! CRC32C. Every failure is a typed [`SnapshotError`]; no input causes a panic.
//! Snapshot plus tail replay is defined to produce exactly the same engine
//! state as a clean replay of every event.

#![forbid(unsafe_code)]

mod commit;
pub mod container;
mod error;
mod gc;
mod policy;
mod recovery;
mod store;

pub use commit::commit_snapshot;
pub use container::{
    BlobKey, COMPRESSION_LEVEL, FLAGS, HEADER_LEN, MAGIC, MAX_STATE_BYTES, Snapshot, VERSION,
    blob_key, parse_blob_key,
};
pub use error::{BudgetKind, SnapshotError};
pub use gc::{
    DEFAULT_MAX_OBJECTS, Gc, GcConfig, GcReport, GcSkip, GcSkipReason, SHARDS_PREFIX,
    SnapshotForcer, WAL_PREFIX,
};
pub use policy::{DEFAULT_MAX_INTERVAL_MS, DEFAULT_MAX_LOG_BYTES, SnapshotPolicy};
pub use recovery::{
    DEFAULT_MAX_REPLAYED_BYTES, DEFAULT_MAX_REPLAYED_RECORDS, Recovery, RecoveryConfig,
    RecoveryReport, recover, recover_into,
};
pub use store::SnapshotStore;

// Re-export the manifest types the public snapshot helpers speak in, so
// callers do not need a direct dependency purely for a `SnapshotPointer`.
pub use aggbalancer_core::{Incarnation, NodeId, ShardId};
pub use aggbalancer_manifest::{
    Manifest, ManifestError, ManifestState, ManifestStore, SealOutcome, SnapshotPointer,
};
