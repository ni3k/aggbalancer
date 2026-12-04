//! Prometheus adapter for the ingest observer seam.
//!
//! `aggbalancer-ingest` exposes [`IngestObserver`] without depending on a
//! metrics library. This module maps each observation onto the v0 metric set
//! owned by [`aggbalancer_metrics::Metrics`].

use std::time::Duration;

use aggbalancer_core::AckMode;
use aggbalancer_ingest::{IngestObservation, IngestObserver};
use aggbalancer_metrics::{AckKind, IngestResult, Metrics};

/// Records ingest outcomes in a daemon [`Metrics`] set.
#[derive(Clone, Debug)]
pub struct IngestMetricsObserver {
    metrics: Metrics,
}

impl IngestMetricsObserver {
    /// Wrap a metric set.
    pub fn new(metrics: Metrics) -> Self {
        Self { metrics }
    }

    /// The shared metric set updated by this observer.
    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }
}

impl IngestObserver for IngestMetricsObserver {
    fn observe(&self, observation: IngestObservation<'_>, elapsed: Duration) {
        match observation {
            IngestObservation::Accepted {
                accepted,
                duplicate,
                ack_mode,
            } => {
                self.metrics.record_ingest(IngestResult::Accepted, accepted);
                if duplicate > 0 {
                    self.metrics
                        .record_ingest(IngestResult::Duplicate, duplicate);
                }
                self.metrics.record_batch(IngestResult::Accepted, 1);
                self.metrics
                    .observe_ack(ack_kind(ack_mode), elapsed.as_secs_f64());
            }
            IngestObservation::Duplicate {
                duplicate,
                ack_mode: _,
            } => {
                self.metrics
                    .record_ingest(IngestResult::Duplicate, duplicate);
            }
            IngestObservation::Forwarded {
                accepted,
                duplicate,
                ..
            } => {
                self.metrics.record_ingest(IngestResult::Accepted, accepted);
                self.metrics
                    .record_ingest(IngestResult::Duplicate, duplicate);
                self.metrics.record_batch(IngestResult::Accepted, 1);
            }
            IngestObservation::Rejected(_) => {
                self.metrics.record_batch(IngestResult::Rejected, 1);
            }
        }
    }
}

const fn ack_kind(ack_mode: AckMode) -> AckKind {
    match ack_mode {
        AckMode::Upload => AckKind::Upload,
        AckMode::Fsync => AckKind::Fsync,
    }
}
