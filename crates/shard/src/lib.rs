//! Shard runtime pieces.
//!
//! This crate currently contains the pieces shared by the shard lifecycle:
//!
//! * [`results`] writes closed-window result objects and reads them back with a
//!   versioned JSON/`Value` codec.
//! * [`query`] merges closed result objects with the engine's open rows.
//!
//! Lifecycle, ownership and handover are deliberately not implemented here;
//! issue #16 builds on these modules.

pub mod query;
pub mod results;

pub use query::{QueryError, QueryService, query, query_engine};
pub use results::{
    RESULT_FORMAT_VERSION, RESULTS_PREFIX, ResultError, ResultKey, ResultSink, decode_window_body,
    decode_window_segment, encode_window_body, encode_window_segment, parse_result_key,
    read_closed, read_closed_key, result_key, write_closed, write_closed_batch,
};
