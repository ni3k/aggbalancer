//! Observability seam for the ingest write path.
//!
//! [`IngestObserver`] receives one [`IngestObservation`] for every completed
//! [`Ingestor::ingest`](crate::Ingestor::ingest) call. The crate itself has no
//! dependency on a metrics library; the daemon plugs a Prometheus adapter into
//! this seam.

use std::time::Duration;

use aggbalancer_core::AckMode;

use crate::error::IngestError;

/// The outcome of one ingest request.
///
/// The variants deliberately carry only the data an observer needs to update
/// counters, histograms or logs. They do not borrow the request or its body.
#[derive(Debug)]
pub enum IngestObservation<'a> {
    /// A request handled by the local shard, with at least one event appended.
    ///
    /// `duplicate` is non-zero when the same batch also contained ids that were
    /// already known. An empty NDJSON body is also reported here with zero
    /// counts.
    Accepted {
        /// Events newly appended by the sink.
        accepted: u64,
        /// Events discarded as duplicates.
        duplicate: u64,
        /// Acknowledgement mode selected for this stream.
        ack_mode: AckMode,
    },

    /// A local request where every event was a duplicate.
    Duplicate {
        /// Events discarded as duplicates.
        duplicate: u64,
        /// Acknowledgement mode selected for this stream.
        ack_mode: AckMode,
    },

    /// The batch was forwarded to the shard owner.
    Forwarded {
        /// HTTP status returned by the owner.
        status: u16,
        /// Accepted count parsed from the owner's response.
        accepted: u64,
        /// Duplicate count parsed from the owner's response.
        duplicate: u64,
    },

    /// The request was rejected with a typed ingest error.
    Rejected(&'a IngestError),
}

/// Receives the outcome of every completed ingest call.
///
/// Implementations are called synchronously on the request path, so they must
/// be cheap and must not block. The daemon's Prometheus adapter only increments
/// in-memory counters.
pub trait IngestObserver: Send + Sync {
    /// Observe one completed request and the time it took.
    fn observe(&self, observation: IngestObservation<'_>, elapsed: Duration);
}
