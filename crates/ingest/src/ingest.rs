//! The testable ingest core.
//!
//! [`Ingestor::ingest`] owns every decision on the write path: size and line
//! limits, NDJSON parsing, shard computation, owner forwarding, deduplication,
//! acknowledgement policy, admission control and the call to [`ShardSink`].

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Instant;

use aggbalancer_core::{AckMode, NodeId, RingDocument, ShardId, StreamName, TenantId, shard_for};
use aggbalancer_placement::RendezvousPlacement;

use crate::backpressure::{Gate, GateStats};
use crate::dedupe::ShardDeduper;
use crate::error::{DEFAULT_RETRY_AFTER_SECS, IngestError};
use crate::event::parse_batch;
use crate::observer::{IngestObservation, IngestObserver};
use crate::policy::{AckPolicy, RuleAckPolicy};
use crate::ring::RingProvider;
use crate::sink::{Forwarded, Forwarder, ShardSink};

/// Limits and tunables for ingest.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IngestConfig {
    /// Maximum request body size in bytes.
    pub max_batch_bytes: usize,
    /// Maximum number of non-empty NDJSON lines in one batch.
    pub max_lines: usize,
    /// Maximum concurrent ingest requests.
    pub max_in_flight: usize,
    /// Maximum concurrent request-body bytes.
    pub max_in_flight_bytes: usize,
    /// Recent event ids remembered per shard. Zero disables deduplication.
    pub dedupe_capacity: usize,
    /// `Retry-After` used for backpressure and other transient failures.
    pub retry_after_secs: u64,
}

impl Default for IngestConfig {
    fn default() -> Self {
        Self {
            max_batch_bytes: 8 * 1024 * 1024,
            max_lines: 10_000,
            max_in_flight: 1_024,
            max_in_flight_bytes: 64 * 1024 * 1024,
            dedupe_capacity: 4_096,
            retry_after_secs: DEFAULT_RETRY_AFTER_SECS,
        }
    }
}

impl IngestConfig {
    /// Set the maximum request body size.
    pub fn with_max_batch_bytes(mut self, max_batch_bytes: usize) -> Self {
        self.max_batch_bytes = max_batch_bytes;
        self
    }

    /// Set the maximum number of non-empty lines.
    pub fn with_max_lines(mut self, max_lines: usize) -> Self {
        self.max_lines = max_lines;
        self
    }

    /// Set the maximum number of in-flight requests.
    pub fn with_max_in_flight(mut self, max_in_flight: usize) -> Self {
        self.max_in_flight = max_in_flight;
        self
    }

    /// Set the maximum number of in-flight request bytes.
    pub fn with_max_in_flight_bytes(mut self, max_in_flight_bytes: usize) -> Self {
        self.max_in_flight_bytes = max_in_flight_bytes;
        self
    }

    /// Set the per-shard deduplication window.
    pub fn with_dedupe_capacity(mut self, dedupe_capacity: usize) -> Self {
        self.dedupe_capacity = dedupe_capacity;
        self
    }

    /// Set the retry hint returned with transient failures.
    pub fn with_retry_after_secs(mut self, retry_after_secs: u64) -> Self {
        self.retry_after_secs = retry_after_secs;
        self
    }
}

/// A successful request.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IngestOutcome {
    /// This node owns the shard and appended locally.
    Local {
        accepted: u64,
        duplicate: u64,
        ack_mode: AckMode,
    },
    /// This node forwarded to the owner and relays the owner's result.
    Forwarded(Forwarded),
}

impl IngestOutcome {
    /// Number of events newly accepted.
    pub fn accepted(&self) -> u64 {
        match self {
            Self::Local { accepted, .. } => *accepted,
            Self::Forwarded(forwarded) => forwarded.accepted,
        }
    }

    /// Number of duplicate events.
    pub fn duplicate(&self) -> u64 {
        match self {
            Self::Local { duplicate, .. } => *duplicate,
            Self::Forwarded(forwarded) => forwarded.duplicate,
        }
    }

    /// Acknowledgement mode for a local append. `None` for a forwarded result,
    /// whose body is relayed unchanged.
    pub fn ack_mode(&self) -> Option<AckMode> {
        match self {
            Self::Local { ack_mode, .. } => Some(*ack_mode),
            Self::Forwarded(_) => None,
        }
    }

    /// True when the request was forwarded to the shard owner.
    pub fn is_forwarded(&self) -> bool {
        matches!(self, Self::Forwarded(_))
    }
}

/// The ingest core.
#[derive(Clone)]
pub struct Ingestor {
    node: NodeId,
    ring: Arc<dyn RingProvider>,
    sink: Arc<dyn ShardSink>,
    forwarder: Arc<dyn Forwarder>,
    ack_policy: Arc<dyn AckPolicy>,
    config: IngestConfig,
    gate: Arc<Gate>,
    dedupe: Arc<ShardDeduper>,
    observer: Option<Arc<dyn IngestObserver>>,
}

impl Ingestor {
    /// Create an ingestor for `node`.
    ///
    /// `ring`, `sink` and `forwarder` are taken by value and stored behind
    /// `Arc`s, so callers can pass either owned fakes or `Arc<Fake>`.
    pub fn new<R, S, F>(node: impl Into<NodeId>, ring: R, sink: S, forwarder: F) -> Self
    where
        R: RingProvider + 'static,
        S: ShardSink + 'static,
        F: Forwarder + 'static,
    {
        let config = IngestConfig::default();
        Self {
            node: node.into(),
            ring: Arc::new(ring),
            sink: Arc::new(sink),
            forwarder: Arc::new(forwarder),
            ack_policy: Arc::new(RuleAckPolicy),
            gate: Gate::new(config.max_in_flight, config.max_in_flight_bytes),
            dedupe: Arc::new(ShardDeduper::new(config.dedupe_capacity)),
            observer: None,
            config,
        }
    }

    /// Replace the limits.
    pub fn with_config(mut self, config: IngestConfig) -> Self {
        self.gate = Gate::new(config.max_in_flight, config.max_in_flight_bytes);
        self.dedupe = Arc::new(ShardDeduper::new(config.dedupe_capacity));
        self.config = config;
        self
    }

    /// Replace the acknowledgement policy.
    pub fn with_ack_policy<A>(mut self, policy: A) -> Self
    where
        A: AckPolicy + 'static,
    {
        self.ack_policy = Arc::new(policy);
        self
    }

    /// Install an observer for every completed ingest request.
    ///
    /// The default is no observer, so the write path has no metrics-library
    /// dependency. When set, [`IngestObserver::observe`] is called exactly once
    /// per return from [`Ingestor::ingest`], including error paths.
    pub fn with_observer(mut self, observer: Arc<dyn IngestObserver>) -> Self {
        self.observer = Some(observer);
        self
    }

    /// Active configuration.
    pub fn config(&self) -> &IngestConfig {
        &self.config
    }

    /// This node's id.
    pub fn node(&self) -> &NodeId {
        &self.node
    }

    /// Current admission counters.
    pub fn gate_stats(&self) -> GateStats {
        self.gate.stats()
    }

    /// Ingest one NDJSON body.
    ///
    /// `forwarded` is true when the request already carried
    /// [`crate::FORWARDED_HEADER`]. If this node is not the owner in that case,
    /// the call returns [`IngestError::ForwardingLoop`] instead of forwarding
    /// again.
    ///
    /// If an observer was installed with [`Ingestor::with_observer`], it is
    /// called exactly once before this method returns, with the elapsed wall
    /// time of the whole call.
    pub async fn ingest(
        &self,
        tenant: &TenantId,
        stream: &StreamName,
        body: &[u8],
        forwarded: bool,
    ) -> Result<IngestOutcome, IngestError> {
        let started = Instant::now();
        let result = self.ingest_inner(tenant, stream, body, forwarded).await;

        if let Some(observer) = &self.observer {
            let observation = match &result {
                Ok(IngestOutcome::Local {
                    accepted,
                    duplicate,
                    ack_mode,
                }) => {
                    if *accepted == 0 && *duplicate > 0 {
                        IngestObservation::Duplicate {
                            duplicate: *duplicate,
                            ack_mode: *ack_mode,
                        }
                    } else {
                        IngestObservation::Accepted {
                            accepted: *accepted,
                            duplicate: *duplicate,
                            ack_mode: *ack_mode,
                        }
                    }
                }
                Ok(IngestOutcome::Forwarded(forwarded)) => IngestObservation::Forwarded {
                    status: forwarded.status,
                    accepted: forwarded.accepted,
                    duplicate: forwarded.duplicate,
                },
                Err(error) => IngestObservation::Rejected(error),
            };
            observer.observe(observation, started.elapsed());
        }

        result
    }

    async fn ingest_inner(
        &self,
        tenant: &TenantId,
        stream: &StreamName,
        body: &[u8],
        forwarded: bool,
    ) -> Result<IngestOutcome, IngestError> {
        if body.len() > self.config.max_batch_bytes {
            return Err(IngestError::BatchTooLarge {
                bytes: body.len(),
                max_bytes: self.config.max_batch_bytes,
            });
        }

        // The permit lives until this future completes or is cancelled. It is
        // acquired before parsing so malformed floods are bounded too.
        let _permit = self
            .gate
            .try_acquire(body.len())
            .ok_or_else(|| IngestError::backpressure(self.config.retry_after_secs))?;

        let events = parse_batch(body, self.config.max_lines)?;
        if events.is_empty() {
            return Ok(IngestOutcome::Local {
                accepted: 0,
                duplicate: 0,
                ack_mode: AckMode::Upload,
            });
        }

        let ring = self.ring.ring();
        let (shard, owner) = self.resolve_owner(&ring, tenant, stream)?;

        if owner != self.node {
            if forwarded {
                return Err(IngestError::ForwardingLoop {
                    shard,
                    owner,
                    node: self.node.clone(),
                    retry_after_secs: self.config.retry_after_secs,
                });
            }

            let address = ring
                .member(&owner)
                .map(|member| member.address.trim().to_owned())
                .unwrap_or_default();
            if address.is_empty() {
                return Err(IngestError::OwnerUnavailable {
                    shard,
                    owner,
                    retry_after_secs: self.config.retry_after_secs,
                });
            }

            let result = self
                .forwarder
                .forward(&address, tenant, stream, body)
                .await?;
            return Ok(IngestOutcome::Forwarded(result));
        }

        let ack_mode = self.ack_policy.ack_mode(&ring, tenant, stream)?;

        // One lock per shard, held across dedupe and append. Two concurrent
        // requests for the same shard therefore observe each other's ids.
        let mut window = self.dedupe.lock(shard).await;

        let mut to_append = Vec::with_capacity(events.len());
        let mut new_ids = Vec::new();
        let mut batch_ids = HashSet::with_capacity(events.len());
        let mut duplicates = 0u64;

        for event in events {
            match event.event_id.clone() {
                Some(id) => {
                    if window.is_seen(&id) || !batch_ids.insert(id.clone()) {
                        duplicates = duplicates.saturating_add(1);
                    } else {
                        new_ids.push(id);
                        to_append.push(event);
                    }
                }
                None => to_append.push(event),
            }
        }

        if to_append.is_empty() {
            return Ok(IngestOutcome::Local {
                accepted: 0,
                duplicate: duplicates,
                ack_mode,
            });
        }

        let ack = self
            .sink
            .append(tenant, stream, shard, &to_append, ack_mode)
            .await?;

        // Only remember ids after the sink confirms the append. A failed
        // append therefore remains retryable rather than being silently lost.
        for id in new_ids {
            window.remember(&id);
        }

        Ok(IngestOutcome::Local {
            accepted: ack.accepted,
            duplicate: duplicates.saturating_add(ack.duplicate),
            ack_mode,
        })
    }

    fn resolve_owner(
        &self,
        ring: &RingDocument,
        tenant: &TenantId,
        stream: &StreamName,
    ) -> Result<(ShardId, NodeId), IngestError> {
        if ring.shard_count == 0 {
            return Err(IngestError::Placement {
                message: "ring has zero shards".to_owned(),
                retry_after_secs: self.config.retry_after_secs,
            });
        }

        let shard = shard_for(tenant, stream, ring.shard_count);
        let assignment = RendezvousPlacement::new().assign(ring)?;
        let owner =
            assignment
                .get(shard as usize)
                .cloned()
                .ok_or_else(|| IngestError::Placement {
                    message: format!("placement did not return shard {shard}"),
                    retry_after_secs: self.config.retry_after_secs,
                })?;
        Ok((shard, owner))
    }
}
