//! Deterministic shard placement.
//!
//! [`RendezvousPlacement`] implements [`aggbalancer_core::Placement`] using
//! weighted rendezvous hashing. Placement is a pure function of the ring
//! document: it reads no clock, random source or environment, and iterates over
//! ordered containers so the result does not depend on hash-map iteration order.
//! Every node can therefore compute the same assignment locally.
//!
//! For each shard the order of operations is:
//!
//! 1. Candidates are members in state `Active`; draining and dead members are
//!    excluded.
//! 2. If `ring.shard_pins` contains the shard, candidates are intersected with
//!    the pin set. An empty intersection is an error naming the shard.
//! 3. A valid override (target active and allowed by the pin) wins.
//! 4. Otherwise the highest weighted-rendezvous score wins, with exact ties
//!    broken by the smallest [`NodeId`].
//!
//! A rule matching `{node: n3}` and carrying a weight replaces that member's
//! ring weight. Invalid effective weights (non-finite or non-positive) are
//! reported as [`aggbalancer_core::Error::Placement`].

use std::collections::BTreeMap;

use aggbalancer_core::{
    Error, Member, MemberState, NodeId, Placement, RingDocument, ShardId, weighted_rendezvous,
};
use aggbalancer_rules::RuleSet;

/// Weighted rendezvous placement.
#[derive(Clone, Copy, Debug, Default)]
pub struct RendezvousPlacement;

impl RendezvousPlacement {
    pub const fn new() -> Self {
        Self
    }

    /// Assigns every shard, compiling the ring's rules.
    ///
    /// This inherent method mirrors [`Placement::assign`] so callers do not
    /// need the trait in scope.
    pub fn assign(&self, ring: &RingDocument) -> Result<Vec<NodeId>, Error> {
        <Self as Placement>::assign(self, ring)
    }

    /// Assigns shards using an already compiled [`RuleSet`].
    ///
    /// This is the same operation as [`Placement::assign`], but lets a caller
    /// that has validated the ring document reuse the compiled rules instead of
    /// recompiling them on every assignment.
    pub fn assign_with_rules(
        &self,
        ring: &RingDocument,
        rules: &RuleSet,
    ) -> Result<Vec<NodeId>, Error> {
        let shard_count = ring.shard_count;

        // Ordered map: iteration order is the deterministic NodeId order used
        // both for scoring and for exact-tie breaking.
        let mut candidates: BTreeMap<&NodeId, &Member> = BTreeMap::new();
        for member in &ring.members {
            if member.state.is_candidate() {
                candidates.entry(&member.id).or_insert(member);
            }
        }

        if shard_count > 0 && candidates.is_empty() {
            return Err(Error::Placement(format!(
                "no active candidates to assign {shard_count} shards"
            )));
        }

        // Resolve weights once. A rule for the node replaces the member weight;
        // otherwise the member's own weight is used.
        let mut weights: BTreeMap<&NodeId, f64> = BTreeMap::new();
        for id in candidates.keys() {
            let member = candidates[id];
            let weight = rules.effective_weight(id).unwrap_or(member.weight);
            if !weight.is_finite() || weight <= 0.0 {
                return Err(Error::Placement(format!(
                    "node {id}: effective weight must be finite and positive, got {weight}"
                )));
            }
            weights.insert(id, weight);
        }

        let mut assignment = Vec::with_capacity(shard_count as usize);
        for shard in 0..shard_count {
            let pin = ring.shard_pins.get(&shard);

            let allowed: Vec<&NodeId> = candidates
                .keys()
                .copied()
                .filter(|id| pin.is_none_or(|nodes| nodes.contains(*id)))
                .collect();

            if allowed.is_empty() {
                let pinned = pin
                    .map(|nodes| {
                        let mut names: Vec<&str> = nodes.iter().map(|node| node.as_ref()).collect();
                        names.sort_unstable();
                        names.join(", ")
                    })
                    .unwrap_or_default();
                return Err(Error::Placement(format!(
                    "shard {shard}: pinned node set [{pinned}] contains no active member"
                )));
            }

            if let Some(target) = ring.overrides.get(&shard)
                && candidates.contains_key(target)
                && pin.is_none_or(|nodes| nodes.contains(target))
            {
                assignment.push(target.clone());
                continue;
            }

            let owner = best_candidate(shard, &allowed, &weights).ok_or_else(|| {
                Error::Placement(format!("shard {shard}: no candidate could be scored"))
            })?;
            assignment.push(owner.clone());
        }

        Ok(assignment)
    }
}

impl Placement for RendezvousPlacement {
    fn assign(&self, ring: &RingDocument) -> Result<Vec<NodeId>, Error> {
        let members: Vec<NodeId> = ring
            .members
            .iter()
            .map(|member| member.id.clone())
            .collect();
        let rules = RuleSet::compile(&ring.rules, &members)?;
        self.assign_with_rules(ring, &rules)
    }
}

/// Scores all allowed candidates for `shard` and returns the winner.
///
/// `allowed` is sorted by `NodeId` (it comes from a `BTreeMap`), so replacing
/// the best score only on a strict improvement breaks exact ties by the
/// smallest id.
fn best_candidate<'a>(
    shard: ShardId,
    allowed: &[&'a NodeId],
    weights: &BTreeMap<&'a NodeId, f64>,
) -> Option<&'a NodeId> {
    let mut best: Option<(&'a NodeId, f64)> = None;
    for node in allowed {
        let weight = weights.get(node)?;
        let score = weighted_rendezvous(shard, node, *weight);
        if best.is_none_or(|(_, best_score)| score > best_score) {
            best = Some((node, score));
        }
    }
    best.map(|(node, _)| node)
}

/// Convenience check used by callers that want to know whether a member may
/// receive new shards.
pub fn is_candidate(member: &Member) -> bool {
    member.state == MemberState::Active
}
