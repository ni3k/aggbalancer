//! Storage and forwarding seams.
//!
//! [`ShardSink`] is implemented by issue #16's shard lifecycle. [`Forwarder`]
//! is implemented by [`crate::ReqwestForwarder`] in production and by fakes in
//! tests.

use std::sync::Arc;

use aggbalancer_core::{AckMode, ShardId, StreamName, TenantId};
use async_trait::async_trait;

use crate::error::IngestError;
use crate::event::IngestEvent;

/// Result of appending one already-deduplicated batch.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AppendAck {
    /// Events newly appended by the sink.
    pub accepted: u64,
    /// Events the sink itself recognized as duplicates (for example during
    /// replay). The ingestor adds these to its own duplicate count.
    pub duplicate: u64,
}

impl AppendAck {
    /// Construct an acknowledgement.
    pub const fn new(accepted: u64, duplicate: u64) -> Self {
        Self {
            accepted,
            duplicate,
        }
    }

    /// An acknowledgement for a batch where every event was new.
    pub fn accepted(count: usize) -> Self {
        Self {
            accepted: count as u64,
            duplicate: 0,
        }
    }
}

/// The local shard lifecycle seam.
///
/// The implementation must be all-or-nothing: returning an error means no
/// event from the batch was made durable, because the ingestor only remembers
/// deduplication ids after a successful return.
#[async_trait]
pub trait ShardSink: Send + Sync {
    /// Append `events` for `(tenant, stream)` to `shard` using `ack`.
    ///
    /// `ack` is [`AckMode::Upload`] by default or [`AckMode::Fsync`] when a
    /// per-stream rule overrides it.
    async fn append(
        &self,
        tenant: &TenantId,
        stream: &StreamName,
        shard: ShardId,
        events: &[IngestEvent],
        ack: AckMode,
    ) -> Result<AppendAck, IngestError>;
}

#[async_trait]
impl<T: ShardSink + ?Sized> ShardSink for Arc<T> {
    async fn append(
        &self,
        tenant: &TenantId,
        stream: &StreamName,
        shard: ShardId,
        events: &[IngestEvent],
        ack: AckMode,
    ) -> Result<AppendAck, IngestError> {
        (**self).append(tenant, stream, shard, events, ack).await
    }
}

/// The owner's response, relayed to the original client.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Forwarded {
    /// HTTP status returned by the owner.
    pub status: u16,
    /// Accepted count parsed from the owner's response.
    pub accepted: u64,
    /// Duplicate count parsed from the owner's response.
    pub duplicate: u64,
    /// The owner's response body. The HTTP layer relays it unchanged.
    pub body: Vec<u8>,
}

impl Forwarded {
    /// Construct a forwarded result.
    pub fn new(status: u16, accepted: u64, duplicate: u64, body: Vec<u8>) -> Self {
        Self {
            status,
            accepted,
            duplicate,
            body,
        }
    }
}

/// Node-to-node forwarding seam.
#[async_trait]
pub trait Forwarder: Send + Sync {
    /// POST the raw NDJSON `body` to `address` for `(tenant, stream)`.
    ///
    /// Implementations must add the [`crate::FORWARDED_HEADER`] marker so a
    /// misdirected request cannot bounce between nodes forever.
    async fn forward(
        &self,
        address: &str,
        tenant: &TenantId,
        stream: &StreamName,
        body: &[u8],
    ) -> Result<Forwarded, IngestError>;
}

#[async_trait]
impl<T: Forwarder + ?Sized> Forwarder for Arc<T> {
    async fn forward(
        &self,
        address: &str,
        tenant: &TenantId,
        stream: &StreamName,
        body: &[u8],
    ) -> Result<Forwarded, IngestError> {
        (**self).forward(address, tenant, stream, body).await
    }
}
