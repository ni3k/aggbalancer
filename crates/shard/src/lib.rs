//! Shard runtime pieces.
//!
//! This crate currently contains the pieces shared by the shard lifecycle:
//!
//! * [`results`] writes closed-window result objects and reads them back with a
//!   versioned JSON/`Value` codec.
//! * [`query`] merges closed result objects with the engine's open rows.
//! * [`manifest`] owns the shard manifest, compare-and-swap epochs, WAL seals
//!   and the writer fence.
//!
//! Full lifecycle orchestration (serving, recovery and handover) is not
//! implemented here; issue #16 builds on these modules and on [`manifest`].

pub mod manifest;
pub mod query;
pub mod results;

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
