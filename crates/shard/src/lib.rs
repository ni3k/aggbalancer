//! Shard runtime pieces.
//!
//! This crate contains the pieces shared by the shard lifecycle:
//!
//! * [`manifest`] (re-exported from `aggbalancer-manifest`) owns the shard
//!   manifest, compare-and-swap epochs, WAL seals and the writer fence.
//! * [`results`] writes closed-window result objects and reads them back with a
//!   versioned JSON/`Value` codec.
//! * [`query`] merges closed result objects with the engine's open rows.
//! * [`lifecycle`] builds the full single-node shard lifecycle on these pieces:
//!   ring-driven ownership, recover-before-claim, serving, snapshots, planned
//!   handover and fenced takeover.
//!
//! The manifest types live in their own crate so that `aggbalancer-snapshot`
//! can depend on them without creating a cycle with this crate.

pub use aggbalancer_manifest as manifest;

pub mod lifecycle;
pub mod query;
pub mod results;

pub use aggbalancer_snapshot::{
    BudgetKind, Recovery, RecoveryConfig, RecoveryReport, Snapshot, SnapshotError, SnapshotPolicy,
    SnapshotStore,
};
/// Alias for callers that name the single-node orchestrator a runtime.
pub use lifecycle::ShardManager as ShardRuntime;
/// Alias for the runtime configuration.
pub use lifecycle::ShardManagerConfig as ShardRuntimeConfig;
pub use lifecycle::{
    RecoveryStats, ShardError, ShardLoadDelta, ShardLoadSample, ShardManager, ShardManagerConfig,
    ShardState, ShardStatus, TickReport,
};
pub use manifest::{
    Fence, FenceGuard, Fenced, MANIFEST_NAME, MANIFESTS_PREFIX, Manifest, ManifestError,
    ManifestState, ManifestStore, SealOutcome, SnapshotPointer, Takeover, decode_manifest,
    encode_manifest, manifest_key, map_upload_collision, parse_manifest_key, seal_key,
};
pub use query::{QueryError, QueryService, query, query_engine};
pub use results::{
    RESULT_FORMAT_VERSION, RESULTS_PREFIX, ResultError, ResultKey, ResultSink, decode_window_body,
    decode_window_segment, encode_window_body, encode_window_segment, parse_result_key,
    read_closed, read_closed_key, result_key, write_closed, write_closed_batch,
};
