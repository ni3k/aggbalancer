//! The ring document: the single versioned object that defines the cluster.
//!
//! Its version is the cluster epoch. Operator changes and balancer changes are
//! both compare-and-swap updates of this object, which is why they cannot race
//! (see `docs/bucket-layout.md` and issue #5).

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::ids::{Epoch, Incarnation, NodeId, ShardId};
use crate::rule::Rule;

/// 4096 shards is about 1.6 MB of manifest objects at 100 nodes and keeps
/// per-shard overhead negligible. The value is fixed at cluster creation.
pub const DEFAULT_SHARD_COUNT: u32 = 4096;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemberState {
    #[default]
    Active,
    Draining,
    Dead,
}

impl MemberState {
    /// Whether placement may assign new shards to this member.
    pub fn is_candidate(self) -> bool {
        matches!(self, Self::Active)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Member {
    pub id: NodeId,
    /// Address advertised to clients and peers.
    #[serde(default)]
    pub address: String,
    /// Relative capacity. 2.0 means twice as many shards as 1.0.
    #[serde(default = "default_weight")]
    pub weight: f64,
    #[serde(default)]
    pub state: MemberState,
    #[serde(default)]
    pub incarnation: Incarnation,
}

fn default_weight() -> f64 {
    1.0
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BalancerConfig {
    #[serde(default = "default_max_moves")]
    pub max_moves_per_minute: u32,
    /// Per-shard cooldown after a move, in seconds.
    #[serde(default = "default_cooldown")]
    pub shard_cooldown_secs: u64,
    /// Allowed relative deviation from a node's weighted share before the
    /// balancer acts.
    #[serde(default = "default_tolerance")]
    pub imbalance_tolerance: f64,
}

fn default_max_moves() -> u32 {
    8
}

fn default_cooldown() -> u64 {
    600
}

fn default_tolerance() -> f64 {
    0.15
}

impl Default for BalancerConfig {
    fn default() -> Self {
        Self {
            max_moves_per_minute: default_max_moves(),
            shard_cooldown_secs: default_cooldown(),
            imbalance_tolerance: default_tolerance(),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct RingDocument {
    /// Cluster epoch. Increases on every compare-and-swap update.
    #[serde(default)]
    pub version: Epoch,
    #[serde(default = "default_shard_count")]
    pub shard_count: u32,
    #[serde(default)]
    pub members: Vec<Member>,
    #[serde(default)]
    pub rules: Vec<Rule>,
    /// Explicit per-shard moves written by the balancer or by `ctl shard move`.
    #[serde(default)]
    pub overrides: BTreeMap<ShardId, NodeId>,
    /// Materialized tenant pins: shards that may only be placed on these nodes.
    ///
    /// Placement sees shard ids, not tenants, so the coordinator resolves a
    /// tenant pin to the set of shards that tenant owns and records it here.
    #[serde(default)]
    pub shard_pins: BTreeMap<ShardId, Vec<NodeId>>,
    /// Shards the balancer must never move (materialized `autobalance: false`
    /// and active reserve windows). Overrides written by an operator still win.
    #[serde(default)]
    pub frozen_shards: BTreeSet<ShardId>,
    #[serde(default)]
    pub balancer: BalancerConfig,
}

fn default_shard_count() -> u32 {
    DEFAULT_SHARD_COUNT
}

impl Default for RingDocument {
    fn default() -> Self {
        Self {
            version: Epoch::default(),
            shard_count: DEFAULT_SHARD_COUNT,
            members: Vec::new(),
            rules: Vec::new(),
            overrides: BTreeMap::new(),
            shard_pins: BTreeMap::new(),
            frozen_shards: BTreeSet::new(),
            balancer: BalancerConfig::default(),
        }
    }
}

impl RingDocument {
    pub fn new(shard_count: u32) -> Self {
        Self {
            shard_count,
            ..Self::default()
        }
    }

    pub fn member(&self, id: &NodeId) -> Option<&Member> {
        self.members.iter().find(|m| &m.id == id)
    }

    pub fn member_mut(&mut self, id: &NodeId) -> Option<&mut Member> {
        self.members.iter_mut().find(|m| &m.id == id)
    }
}
