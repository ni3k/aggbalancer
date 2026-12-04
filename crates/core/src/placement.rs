//! The placement seam.
//!
//! The signature is `Assign(members, weights, rules, overrides, shardCount) ->
//! []NodeID`. The implementation (issue #2) is pure and deterministic: every
//! node computes it locally from the ring document, so no assignment is ever
//! shipped over the network.

use crate::error::Error;
use crate::ids::{NodeId, ShardId};
use crate::ring::RingDocument;

pub trait Placement: Send + Sync {
    /// Assigns every shard in `0..ring.shard_count` to exactly one node.
    fn assign(&self, ring: &RingDocument) -> Result<Vec<NodeId>, Error>;

    /// Convenience wrapper for a single shard.
    fn assign_one(&self, ring: &RingDocument, shard: ShardId) -> Result<NodeId, Error> {
        let assignment = self.assign(ring)?;
        assignment
            .get(shard as usize)
            .cloned()
            .ok_or_else(|| Error::Placement(format!("shard {shard} out of range")))
    }
}
