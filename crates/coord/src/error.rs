//! Errors returned by the coordination primitives.

use aggbalancer_core::{Incarnation, NodeId, StoreError};

pub type Result<T, E = CoordError> = std::result::Result<T, E>;

/// A writer was fenced: the stored lease belongs to another node or another
/// incarnation of the same node.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "fenced: lease is held by {stored_node} incarnation {stored_incarnation:?}, \
     attempted {attempted_node} incarnation {attempted_incarnation:?}"
)]
pub struct Fenced {
    pub stored_node: NodeId,
    pub stored_incarnation: Incarnation,
    pub attempted_node: NodeId,
    pub attempted_incarnation: Incarnation,
}

#[derive(Debug, thiserror::Error)]
pub enum CoordError {
    #[error("object store: {0}")]
    ObjectStore(#[from] StoreError),

    #[error("malformed JSON at {key}: {source}")]
    Malformed {
        key: String,
        #[source]
        source: serde_json::Error,
    },

    #[error("could not encode document: {0}")]
    Encode(#[from] serde_json::Error),

    #[error("lease for node {0} not found")]
    LeaseNotFound(NodeId),

    #[error("lease for node {0} already exists")]
    LeaseExists(NodeId),

    #[error(transparent)]
    Fenced(#[from] Fenced),

    #[error("lease update contention for node {node} after {attempts} attempts")]
    LeaseContention { node: NodeId, attempts: u32 },

    #[error("ring document not found")]
    RingNotFound,

    #[error("ring document already exists")]
    RingExists,

    #[error("ring version overflow")]
    RingVersionOverflow,

    #[error("ring version mismatch: expected {expected}, got {got}")]
    RingVersionMismatch { expected: u64, got: u64 },

    #[error("ring update contention after {attempts} attempts")]
    RingContention { attempts: u32 },

    #[error("ring history version {0} not found")]
    HistoryNotFound(u64),

    #[error("invalid ring document: {0}")]
    InvalidRing(String),

    #[error("controller lease is held by node {node} at incarnation {incarnation:?}")]
    ControllerHeld {
        node: NodeId,
        incarnation: Incarnation,
    },

    #[error("controller lease expired locally; renewal refused")]
    ControllerExpired,

    #[error("controller acquire contention after {attempts} attempts")]
    ControllerContention { attempts: u32 },
}
