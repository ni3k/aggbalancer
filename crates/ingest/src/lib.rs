//! HTTP ingest and owner forwarding.
//!
//! The write path in `docs/architecture.md` §3 is:
//!
//! 1. a client POSTs NDJSON to any node;
//! 2. the node computes the shard and forwards the raw batch if it is not the
//!    owner;
//! 3. the owner appends to its local WAL and uploads it;
//! 4. the client is acknowledged under the stream's [`AckMode`].
//!
//! All of those decisions live in [`Ingestor`]. The HTTP module is deliberately
//! thin: it extracts the body, calls [`Ingestor::ingest`] and turns the
//! [`IngestOutcome`] or [`IngestError`] into a response. Tests can therefore
//! exercise the whole write path without an HTTP listener.
//!
//! The two storage seams are [`ShardSink`] and [`Forwarder`]. Issue #16 plugs
//! the real shard lifecycle into `ShardSink`; [`ReqwestForwarder`] is the real
//! node-to-node forwarder.
//!
//! ```no_run
//! use std::sync::Arc;
//!
//! use aggbalancer_core::RingDocument;
//! use aggbalancer_ingest::{
//!     IngestConfig, Ingestor, ReqwestForwarder, StaticRing, ShardSink, Forwarder,
//! };
//!
//! # async fn example<S, F>(sink: S, forwarder: F) -> Result<(), Box<dyn std::error::Error>>
//! # where S: ShardSink + 'static, F: Forwarder + 'static {
//! let ring = StaticRing::new(RingDocument::default());
//! let ingestor = Arc::new(
//!     Ingestor::new("n1", ring, sink, forwarder)
//!         .with_config(IngestConfig::default()),
//! );
//! let app = aggbalancer_ingest::router(ingestor);
//! # let _ = app;
//! # Ok(())
//! # }
//! ```

#![forbid(unsafe_code)]

mod backpressure;
mod dedupe;
mod error;
mod event;
mod forward;
mod http;
mod ingest;
mod observer;
mod policy;
mod ring;
mod sink;

pub use backpressure::GateStats;
pub use error::IngestError;
pub use event::IngestEvent;
pub use forward::ReqwestForwarder;
pub use http::{FORWARDED_HEADER, ingest_handler, router};
pub use ingest::{IngestConfig, IngestOutcome, Ingestor};
pub use observer::{IngestObservation, IngestObserver};
pub use policy::{AckPolicy, RuleAckPolicy};
pub use ring::{RingProvider, SharedRing, StaticRing};
pub use sink::{AppendAck, Forwarded, Forwarder, ShardSink};

pub use aggbalancer_core::AckMode;
