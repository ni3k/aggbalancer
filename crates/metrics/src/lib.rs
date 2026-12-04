//! Prometheus metrics for aggbalancer (issue #20).
//!
//! [`Metrics`] owns the v0 metric set in a private [`prometheus::Registry`], so
//! creating it never touches global process state and tests can run in parallel.
//! Cloning is cheap: every clone shares one `Arc`.
//!
//! ```
//! use aggbalancer_metrics::{AckKind, IngestResult, Metrics};
//!
//! let metrics = Metrics::new();
//! metrics.record_ingest(IngestResult::Accepted, 12);
//! metrics.record_batch(IngestResult::Accepted, 1);
//! metrics.observe_ack(AckKind::Upload, 0.004);
//! metrics.set_desired_nodes(4);
//!
//! let text = metrics.render();
//! assert!(text.contains("aggbalancer_ingest_events_total{result=\"accepted\"} 12"));
//! ```
//!
//! # Naming
//!
//! Every name starts with `aggbalancer_`. The names are part of the v0
//! contract and are covered by tests:
//!
//! | Metric | Type | Labels |
//! |--------|------|--------|
//! | `aggbalancer_ingest_events_total` | counter | `result` |
//! | `aggbalancer_ingest_batches_total` | counter | `result` |
//! | `aggbalancer_ack_latency_seconds` | histogram | `ack` |
//! | `aggbalancer_upload_lag_seconds` | gauge | |
//! | `aggbalancer_snapshot_bytes` | histogram | |
//! | `aggbalancer_snapshot_duration_seconds` | histogram | |
//! | `aggbalancer_replay_duration_seconds` | histogram | |
//! | `aggbalancer_replay_records` | histogram | |
//! | `aggbalancer_imbalance_ratio` | gauge | |
//! | `aggbalancer_shard_state` | gauge | `state` |
//! | `aggbalancer_desired_nodes` | gauge | |
//! | `aggbalancer_gc_bytes_reclaimed_total` | counter | |
//! | `aggbalancer_gc_objects_reclaimed_total` | counter | |
//!
//! # Serving
//!
//! [`router`] returns an axum router with `GET /metrics` in the Prometheus text
//! exposition format:
//!
//! ```no_run
//! use aggbalancer_metrics::{Metrics, router};
//!
//! # async fn serve() {
//! let metrics = Metrics::new();
//! let app = router(metrics);
//! let listener = tokio::net::TcpListener::bind("0.0.0.0:9090").await.unwrap();
//! axum::serve(listener, app).await.unwrap();
//! # }
//! ```

use std::sync::Arc;

use axum::{Router, extract::State, http::header, response::IntoResponse, routing::get};
use prometheus::{
    Gauge, Histogram, HistogramOpts, HistogramVec, IntCounter, IntCounterVec, IntGaugeVec, Opts,
    Registry, TextEncoder,
};

/// Content type of the Prometheus text exposition format.
pub const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

const DURATION_BUCKETS: &[f64] = &[
    0.000_1, 0.000_5, 0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1.0, 5.0, 30.0,
];

const BYTE_BUCKETS: &[f64] = &[
    1_024.0,
    4_096.0,
    16_384.0,
    65_536.0,
    262_144.0,
    1_048_576.0,
    4_194_304.0,
    16_777_216.0,
    67_108_864.0,
];

const REPLAY_RECORD_BUCKETS: &[f64] = &[0.0, 100.0, 1_000.0, 10_000.0, 100_000.0, 1_000_000.0];

/// Outcome label for ingest events and batches.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IngestResult {
    /// Accepted into the write path.
    Accepted,
    /// Deduplicated by event id or otherwise already known.
    Duplicate,
    /// Rejected by validation, backpressure or another terminal error.
    Rejected,
}

impl IngestResult {
    /// Value used for the `result` label.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Accepted => "accepted",
            Self::Duplicate => "duplicate",
            Self::Rejected => "rejected",
        }
    }
}

impl std::fmt::Display for IngestResult {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Acknowledgement mode label for the ack latency histogram.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AckKind {
    /// Acknowledged after the WAL batch was uploaded.
    Upload,
    /// Acknowledged after the local WAL fsync.
    Fsync,
}

impl AckKind {
    /// Value used for the `ack` label.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Upload => "upload",
            Self::Fsync => "fsync",
        }
    }
}

impl std::fmt::Display for AckKind {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Common shard-state label values. Callers may use any string.
pub mod shard_state {
    /// The shard is served by its owner.
    pub const OWNED: &str = "owned";
    /// The shard is being recovered or loaded.
    pub const RECOVERING: &str = "recovering";
    /// Ownership was released for a planned handover.
    pub const RELEASED: &str = "released";
    /// The shard is fenced while a new owner takes over.
    pub const SEALED: &str = "sealed";
}

/// The v0 metric set.
///
/// See the crate documentation for the metric names and labels.
#[derive(Clone)]
pub struct Metrics {
    inner: Arc<Inner>,
}

struct Inner {
    registry: Registry,
    ingest_events: IntCounterVec,
    ingest_batches: IntCounterVec,
    ack_latency: HistogramVec,
    upload_lag: Gauge,
    snapshot_bytes: Histogram,
    snapshot_duration: Histogram,
    replay_duration: Histogram,
    replay_records: Histogram,
    imbalance_ratio: Gauge,
    shard_state: IntGaugeVec,
    desired_nodes: Gauge,
    gc_bytes: IntCounter,
    gc_objects: IntCounter,
}

impl std::fmt::Debug for Metrics {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Metrics").finish_non_exhaustive()
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

impl Metrics {
    /// Creates the metric set in a fresh registry.
    ///
    /// This cannot fail in practice: the names are static and the registry is
    /// private, so there are no collisions. Use [`Metrics::try_new`] when a
    /// failure must be returned instead of panicking.
    #[must_use]
    pub fn new() -> Self {
        Self::try_new().expect("static metric names are valid and unique")
    }

    /// Fallible constructor for [`Metrics`].
    pub fn try_new() -> Result<Self, prometheus::Error> {
        let registry = Registry::new();

        let ingest_events = IntCounterVec::new(
            Opts::new(
                "aggbalancer_ingest_events_total",
                "Events accepted, deduplicated or rejected by the ingest path.",
            ),
            &["result"],
        )?;
        registry.register(Box::new(ingest_events.clone()))?;

        let ingest_batches = IntCounterVec::new(
            Opts::new(
                "aggbalancer_ingest_batches_total",
                "Batches accepted, deduplicated or rejected by the ingest path.",
            ),
            &["result"],
        )?;
        registry.register(Box::new(ingest_batches.clone()))?;

        let ack_latency = HistogramVec::new(
            HistogramOpts::new(
                "aggbalancer_ack_latency_seconds",
                "Time from accepting a batch until the client acknowledgement.",
            )
            .buckets(DURATION_BUCKETS.to_vec()),
            &["ack"],
        )?;
        registry.register(Box::new(ack_latency.clone()))?;

        let upload_lag = Gauge::new(
            "aggbalancer_upload_lag_seconds",
            "Age of the oldest WAL batch not yet uploaded.",
        )?;
        registry.register(Box::new(upload_lag.clone()))?;

        let snapshot_bytes = Histogram::with_opts(
            HistogramOpts::new(
                "aggbalancer_snapshot_bytes",
                "Encoded size of a committed snapshot blob.",
            )
            .buckets(BYTE_BUCKETS.to_vec()),
        )?;
        registry.register(Box::new(snapshot_bytes.clone()))?;

        let snapshot_duration = Histogram::with_opts(
            HistogramOpts::new(
                "aggbalancer_snapshot_duration_seconds",
                "Time spent capturing and committing a snapshot.",
            )
            .buckets(DURATION_BUCKETS.to_vec()),
        )?;
        registry.register(Box::new(snapshot_duration.clone()))?;

        let replay_duration = Histogram::with_opts(
            HistogramOpts::new(
                "aggbalancer_replay_duration_seconds",
                "Time spent recovering a shard from a snapshot and WAL tail.",
            )
            .buckets(DURATION_BUCKETS.to_vec()),
        )?;
        registry.register(Box::new(replay_duration.clone()))?;

        let replay_records = Histogram::with_opts(
            HistogramOpts::new(
                "aggbalancer_replay_records",
                "Number of WAL records replayed during one recovery.",
            )
            .buckets(REPLAY_RECORD_BUCKETS.to_vec()),
        )?;
        registry.register(Box::new(replay_records.clone()))?;

        let imbalance_ratio = Gauge::new(
            "aggbalancer_imbalance_ratio",
            "Weighted load imbalance ratio computed by the balancer.",
        )?;
        registry.register(Box::new(imbalance_ratio.clone()))?;

        let shard_state = IntGaugeVec::new(
            Opts::new(
                "aggbalancer_shard_state",
                "Number of shards by lifecycle state.",
            ),
            &["state"],
        )?;
        registry.register(Box::new(shard_state.clone()))?;

        let desired_nodes = Gauge::new(
            "aggbalancer_desired_nodes",
            "Node count published for an external autoscaler.",
        )?;
        registry.register(Box::new(desired_nodes.clone()))?;

        let gc_bytes = IntCounter::new(
            "aggbalancer_gc_bytes_reclaimed_total",
            "Bytes reclaimed by WAL and snapshot garbage collection.",
        )?;
        registry.register(Box::new(gc_bytes.clone()))?;

        let gc_objects = IntCounter::new(
            "aggbalancer_gc_objects_reclaimed_total",
            "Objects reclaimed by WAL and snapshot garbage collection.",
        )?;
        registry.register(Box::new(gc_objects.clone()))?;

        // Materialize the finite label sets up front so dashboards see a zero
        // series before the first event, not a missing one.
        for result in [
            IngestResult::Accepted,
            IngestResult::Duplicate,
            IngestResult::Rejected,
        ] {
            ingest_events.with_label_values(&[result.as_str()]);
            ingest_batches.with_label_values(&[result.as_str()]);
        }
        for kind in [AckKind::Upload, AckKind::Fsync] {
            ack_latency.with_label_values(&[kind.as_str()]);
        }
        for state in [
            shard_state::OWNED,
            shard_state::RECOVERING,
            shard_state::RELEASED,
            shard_state::SEALED,
        ] {
            shard_state.with_label_values(&[state]);
        }

        Ok(Self {
            inner: Arc::new(Inner {
                registry,
                ingest_events,
                ingest_batches,
                ack_latency,
                upload_lag,
                snapshot_bytes,
                snapshot_duration,
                replay_duration,
                replay_records,
                imbalance_ratio,
                shard_state,
                desired_nodes,
                gc_bytes,
                gc_objects,
            }),
        })
    }

    /// Adds `events` to the ingest event counter for `result`.
    pub fn record_ingest(&self, result: IngestResult, events: u64) {
        self.inner
            .ingest_events
            .with_label_values(&[result.as_str()])
            .inc_by(events);
    }

    /// Adds `batches` to the ingest batch counter for `result`.
    pub fn record_batch(&self, result: IngestResult, batches: u64) {
        self.inner
            .ingest_batches
            .with_label_values(&[result.as_str()])
            .inc_by(batches);
    }

    /// Records one acknowledgement latency observation in seconds.
    pub fn observe_ack(&self, kind: AckKind, seconds: f64) {
        self.inner
            .ack_latency
            .with_label_values(&[kind.as_str()])
            .observe(seconds);
    }

    /// Sets the current upload lag in seconds.
    pub fn set_upload_lag(&self, seconds: f64) {
        self.inner.upload_lag.set(seconds);
    }

    /// Records one snapshot's encoded size and capture/commit duration.
    pub fn observe_snapshot(&self, bytes: u64, seconds: f64) {
        self.inner.snapshot_bytes.observe(bytes as f64);
        self.inner.snapshot_duration.observe(seconds);
    }

    /// Records one recovery's duration and number of replayed records.
    pub fn observe_replay(&self, seconds: f64, records: u64) {
        self.inner.replay_duration.observe(seconds);
        self.inner.replay_records.observe(records as f64);
    }

    /// Sets the current weighted imbalance ratio.
    pub fn set_imbalance_ratio(&self, ratio: f64) {
        self.inner.imbalance_ratio.set(ratio);
    }

    /// Sets the number of shards in `state`.
    pub fn set_shard_state(&self, state: &str, count: u64) {
        let count = i64::try_from(count).unwrap_or(i64::MAX);
        self.inner
            .shard_state
            .with_label_values(&[state])
            .set(count);
    }

    /// Sets the published desired node count.
    pub fn set_desired_nodes(&self, nodes: u64) {
        self.inner.desired_nodes.set(nodes as f64);
    }

    /// Adds reclaimed bytes and objects to the GC counters.
    pub fn add_gc_reclaimed(&self, bytes: u64, objects: u64) {
        self.inner.gc_bytes.inc_by(bytes);
        self.inner.gc_objects.inc_by(objects);
    }

    /// Renders every registered metric in the Prometheus text exposition format.
    #[must_use]
    pub fn render(&self) -> String {
        let encoder = TextEncoder::new();
        encoder
            .encode_to_string(&self.inner.registry.gather())
            .expect("registered metric families are valid")
    }
}

/// Returns an axum router serving `GET /metrics`.
pub fn router(metrics: Metrics) -> Router {
    Router::new()
        .route("/metrics", get(metrics_handler))
        .with_state(metrics)
}

async fn metrics_handler(State(metrics): State<Metrics>) -> impl IntoResponse {
    ([(header::CONTENT_TYPE, CONTENT_TYPE)], metrics.render())
}
