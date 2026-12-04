//! Like/unlike example for the aggbalancer Rust workspace.
//!
//! This crate is an end-to-end example, not a core component. It wires the SQL
//! front-end, the plan engine, the real shard lifecycle and a local object store
//! into a small HTTP service:
//!
//! * [`LikesService`] owns one [`aggbalancer_shard::ShardManager`] on a
//!   single-node ring.
//! * Events are appended with [`aggbalancer_core::AckMode::Upload`] and
//!   deduplicated by an optional event id in a bounded window.
//! * `like - unlike` is merged in the read path.
//! * [`http::router`] exposes `POST /likes`, `GET /users/{user}/likes` and
//!   `GET /healthz`.
//!
//! See `README.md` for curl examples and the exact window semantics.

#![forbid(unsafe_code)]

pub mod http;
pub mod service;

pub use http::router;
pub use service::{
    Action, BreakdownRow, DEFAULT_DEDUPE_CAPACITY, DEFAULT_SHARD_COUNT, LIKES_SQL, LikeCounts,
    LikeEvent, LikesConfig, LikesError, LikesService, PostBreakdown, RecordOutcome, STREAM, TENANT,
    UserSummary, VIEW, WINDOW_MS, open_local,
};
