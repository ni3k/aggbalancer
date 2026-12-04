//! Errors returned by the load-report and balancer APIs.
//!
//! Every failure path is typed. Loading a report that is absent is `Ok(None)`
//! for [`crate::LoadStore::read`]; callers that require a report use
//! [`crate::LoadStore::read_required`] to get [`BalancerError::MissingLoadReport`].
//! Malformed reports never panic the balancer.

use aggbalancer_core::{Incarnation, NodeId, ShardId, StoreError};

/// A typed load-report or balancing failure.
#[derive(Debug, thiserror::Error)]
pub enum BalancerError {
    #[error("object store: {0}")]
    ObjectStore(#[from] StoreError),

    #[error("json: {0}")]
    Json(#[from] serde_json::Error),

    #[error("malformed load report `{key}`: {message}")]
    MalformedLoadReport { key: String, message: String },

    #[error("missing load report for node {node}")]
    MissingLoadReport { node: NodeId },

    #[error("duplicate load report for node {node} incarnation {incarnation:?}")]
    DuplicateLoadReport {
        node: NodeId,
        incarnation: Incarnation,
    },

    #[error("invalid load value for node {node}, shard {shard}: {field} = {value}")]
    InvalidLoadValue {
        node: NodeId,
        shard: ShardId,
        field: &'static str,
        value: f64,
    },

    #[error("invalid load report for node {node}: {message}")]
    InvalidLoadReport { node: NodeId, message: String },

    #[error("invalid balancer configuration: {0}")]
    Config(String),

    #[error("invalid ring: {0}")]
    Ring(String),

    #[error("placement failed: {0}")]
    Placement(String),

    #[error("core: {0}")]
    Core(#[from] aggbalancer_core::Error),
}
