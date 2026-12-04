//! Acknowledgement policy.
//!
//! The default is [`AckMode::Upload`]. A matching `ack` rule overrides it for
//! one stream (for example `{tenant: acme, stream: audit} -> fsync`); the
//! validated rule lookup lives in `aggbalancer-rules`.

use std::sync::Arc;

use aggbalancer_core::{AckMode, RingDocument, StreamName, TenantId};
use aggbalancer_rules::RuleSet;

use crate::error::IngestError;

/// Selects the acknowledgement mode for a stream.
pub trait AckPolicy: Send + Sync {
    /// Look up the mode using the ring document's rules.
    fn ack_mode(
        &self,
        ring: &RingDocument,
        tenant: &TenantId,
        stream: &StreamName,
    ) -> Result<AckMode, IngestError>;
}

impl<T: AckPolicy + ?Sized> AckPolicy for Arc<T> {
    fn ack_mode(
        &self,
        ring: &RingDocument,
        tenant: &TenantId,
        stream: &StreamName,
    ) -> Result<AckMode, IngestError> {
        (**self).ack_mode(ring, tenant, stream)
    }
}

/// Rule-driven policy with the architecture's upload default.
#[derive(Clone, Copy, Debug, Default)]
pub struct RuleAckPolicy;

impl RuleAckPolicy {
    /// Create the policy.
    pub const fn new() -> Self {
        Self
    }
}

impl AckPolicy for RuleAckPolicy {
    fn ack_mode(
        &self,
        ring: &RingDocument,
        tenant: &TenantId,
        stream: &StreamName,
    ) -> Result<AckMode, IngestError> {
        let members: Vec<_> = ring
            .members
            .iter()
            .map(|member| member.id.clone())
            .collect();
        let rules =
            RuleSet::compile(&ring.rules, &members).map_err(|error| IngestError::InvalidRules {
                message: error.to_string(),
            })?;
        Ok(rules.ack_mode(tenant, stream))
    }
}
