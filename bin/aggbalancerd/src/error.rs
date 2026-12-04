//! Typed daemon failures. None of these are produced by panicking.

use std::net::SocketAddr;

use aggbalancer_coord::CoordError;
use aggbalancer_core::{NodeId, StoreError};
use aggbalancer_plan::PlanError;
use aggbalancer_shard::ShardError;

use crate::config::ConfigError;

/// Every failure of startup, serving or shutdown.
#[derive(Debug, thiserror::Error)]
pub enum DaemonError {
    /// Invalid command line or environment configuration.
    #[error(transparent)]
    Config(#[from] ConfigError),

    /// The object store failed.
    #[error("object store: {0}")]
    Store(#[from] StoreError),

    /// Coordination primitive failed.
    #[error("coordination: {0}")]
    Coord(#[from] CoordError),

    /// Shard lifecycle failed.
    #[error("shard: {0}")]
    Shard(#[from] ShardError),

    /// The default plan could not be built.
    #[error("plan: {0}")]
    Plan(#[from] PlanError),

    /// Load reports or the balancer failed.
    #[error("balancer: {0}")]
    Balancer(#[from] aggbalancer_balancer::BalancerError),

    /// Metrics could not be registered.
    #[error("metrics: {0}")]
    Metrics(String),

    /// Local filesystem setup failed.
    #[error("io: {0}")]
    Io(#[from] std::io::Error),

    /// No ring document exists and `--init` was not passed.
    #[error(
        "ring document not found at cluster/ring; rerun with --init to bootstrap \
         a single-node ring"
    )]
    RingMissing,

    /// An existing ring uses a different fixed shard count.
    #[error("existing ring has {ring_shards} shards but --shard-count is {configured}")]
    ShardCountMismatch {
        /// Shard count in the ring document.
        ring_shards: u32,
        /// Value passed on the command line.
        configured: u32,
    },

    /// The requested backend is not available in this build.
    #[error("store backend {backend} is not available: {message}")]
    UnsupportedStore {
        /// Backend name.
        backend: String,
        /// What the operator can do about it.
        message: String,
    },

    /// The node lease belongs to another live incarnation.
    #[error(
        "lease for node {node} is held by incarnation {stored} but this process \
         started as incarnation {attempted}; stop the other process or use a \
         different --node-id"
    )]
    LeaseHeld {
        /// Node identifier.
        node: NodeId,
        /// Incarnation currently stored in the lease.
        stored: u64,
        /// Incarnation this process would use.
        attempted: u64,
    },

    /// The TCP listener could not bind.
    #[error("could not bind {address}: {source}")]
    Bind {
        /// Requested address.
        address: SocketAddr,
        /// Underlying I/O error.
        #[source]
        source: std::io::Error,
    },

    /// The HTTP server stopped with an error.
    #[error("http server: {0}")]
    Serve(String),
}

impl DaemonError {
    /// Process exit code. Configuration errors may use clap's code (2 for a
    /// usage error, 0 for help/version); every other failure is 1.
    #[must_use]
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::Config(error) => error.exit_code(),
            _ => 1,
        }
    }
}
