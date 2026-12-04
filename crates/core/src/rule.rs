//! Declarative rules.
//!
//! Rules are stored in the ring document, validated on write (issues #3, #18)
//! and consulted by placement. A rule matches a `(tenant, stream, node)` triple;
//! missing fields are wildcards.

use serde::{Deserialize, Serialize};

use crate::ids::{NodeId, StreamName, TenantId};

/// Which events are acknowledged after the WAL batch reaches the object store
/// (`upload`, the default) or after the local fsync (`fsync`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AckMode {
    #[default]
    Upload,
    Fsync,
}

/// Restricts a tenant's shards to a set of dedicated nodes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Pin {
    pub nodes: Vec<NodeId>,
}

/// Expected load for a tenant in a time range. Informational for the balancer.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Reserve {
    pub nodes: u32,
    /// RFC 3339 timestamp.
    pub from: String,
    /// RFC 3339 timestamp.
    pub until: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuleMatch {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tenant: Option<TenantId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stream: Option<StreamName>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<NodeId>,
}

impl RuleMatch {
    pub fn matches(
        &self,
        tenant: Option<&TenantId>,
        stream: Option<&StreamName>,
        node: Option<&NodeId>,
    ) -> bool {
        self.tenant.as_ref().is_none_or(|t| Some(t) == tenant)
            && self.stream.as_ref().is_none_or(|s| Some(s) == stream)
            && self.node.as_ref().is_none_or(|n| Some(n) == node)
    }
}

/// One declarative rule. Exactly one action field must be set; the `rules` crate
/// enforces that on write.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Rule {
    #[serde(rename = "match")]
    pub matcher: RuleMatch,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pin: Option<Pin>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ack: Option<AckMode>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weight: Option<f64>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub autobalance: Option<bool>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserve: Option<Reserve>,
}

impl Rule {
    /// Number of action fields that are set.
    pub fn action_count(&self) -> usize {
        [
            self.pin.is_some(),
            self.ack.is_some(),
            self.weight.is_some(),
            self.autobalance.is_some(),
            self.reserve.is_some(),
        ]
        .into_iter()
        .filter(|set| *set)
        .count()
    }

    pub fn is_empty_match(&self) -> bool {
        self.matcher.tenant.is_none()
            && self.matcher.stream.is_none()
            && self.matcher.node.is_none()
    }
}
