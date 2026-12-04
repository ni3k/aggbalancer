//! `aggbalancerd` runs one cluster node.
//!
//! The daemon is deliberately thin: configuration, store/ring bootstrap,
//! background loops and an HTTP router. The deterministic behaviour lives in
//! `aggbalancer-shard`, `aggbalancer-coord`, `aggbalancer-plan` and
//! `aggbalancer-ingest`.
//!
//! ```no_run
//! use aggbalancerd::{Config, run};
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let config = Config::parse()?;
//! run(config).await?;
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]

mod balancer;
mod config;
mod error;
mod http;
mod ingest_metrics;
mod load;
mod node;
mod store;

use tokio::net::TcpListener;

pub use balancer::{BalancerAdapter, BalancerMetrics};
pub use config::{
    Config, ConfigError, DEFAULT_BIND, DEFAULT_SHARD_COUNT, DEFAULT_STORE, DEFAULT_STREAM,
    DEFAULT_TENANT, DEFAULT_VIEW, DEFAULT_WAL_DIR, StoreSpec,
};
pub use error::DaemonError;
pub use ingest_metrics::IngestMetricsObserver;
pub use load::{LOAD_REPORT_INTERVAL_MS, LoadReporter, build_load_report};
pub use node::{
    CONTROLLER_INTERVAL_MS, DEMO_WINDOW_MS, LIFECYCLE_TICK_MS, RING_POLL_INTERVAL_MS, RunningNode,
    default_plan, open_store,
};
pub use store::SharedStore;

/// Initialise the tracing subscriber once. Safe to call from tests; a second
/// call is ignored rather than panicking.
pub fn init_tracing() {
    use tracing_subscriber::EnvFilter;

    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
}

/// Start a node, serve HTTP and shut it down cleanly on Ctrl-C/SIGTERM.
pub async fn run(config: Config) -> Result<(), DaemonError> {
    let mut node = RunningNode::start(config).await?;
    let bind = node.bind();
    let app = node.router();

    let listener = match TcpListener::bind(bind).await {
        Ok(listener) => listener,
        Err(source) => {
            // The node is already running; do not leave its lease or shards
            // behind when the listener cannot bind.
            let _ = node.shutdown().await;
            return Err(DaemonError::Bind {
                address: bind,
                source,
            });
        }
    };
    tracing::info!(
        node = %node.config().node_id,
        %bind,
        ring_version = ?node.manager().ring_version(),
        shards = node.manager().shard_ids().len(),
        "aggbalancerd listening"
    );

    let served = axum::serve(listener, app)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .map_err(|error| DaemonError::Serve(error.to_string()));

    let shutdown = node.shutdown().await;
    served?;
    shutdown?;
    Ok(())
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};

        if let Ok(mut terminate) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = terminate.recv() => {}
            }
            return;
        }
    }

    let _ = tokio::signal::ctrl_c().await;
}
