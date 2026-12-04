//! Error type shared by the contracts.

use crate::object_store::StoreError;

pub type Result<T, E = Error> = std::result::Result<T, E>;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("object store: {0}")]
    ObjectStore(#[from] StoreError),

    #[error("invalid ring document: {0}")]
    Ring(String),

    #[error("invalid placement: {0}")]
    Placement(String),

    #[error("invalid rule: {0}")]
    Rule(String),

    #[error("wal: {0}")]
    Wal(String),

    #[error("snapshot: {0}")]
    Snapshot(String),

    #[error("plan: {0}")]
    Plan(String),

    #[error("query: {0}")]
    Query(String),

    #[error("ingest: {0}")]
    Ingest(String),
}
