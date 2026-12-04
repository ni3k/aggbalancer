//! Errors produced by the simulation harness.

/// Errors from building or driving a simulation.
#[derive(Debug, thiserror::Error)]
pub enum SimError {
    #[error("placement: {0}")]
    Placement(#[from] aggbalancer_core::Error),

    #[error("plan: {0}")]
    Plan(#[from] aggbalancer_plan::PlanError),

    #[error("shard runtime: {0}")]
    Shard(#[from] aggbalancer_shard::ShardError),

    #[error("ingest: {0}")]
    Ingest(#[from] aggbalancer_ingest::IngestError),

    #[error("model: {0}")]
    Model(String),

    #[error("store: {0}")]
    Store(String),

    #[error("scenario: {0}")]
    Scenario(String),
}

pub type Result<T, E = SimError> = std::result::Result<T, E>;
