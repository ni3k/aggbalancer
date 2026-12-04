//! Hashing primitives used by placement.
//!
//! These are pure functions of their inputs. Nothing here reads a clock, a
//! random source or local state, so every node computes the same placement.

use xxhash_rust::xxh3::xxh3_64;

use crate::ids::{NodeId, ShardId, StreamName, TenantId};

/// Maps a `(tenant, stream)` pair to a shard.
///
/// The tenant and stream are separated by a zero byte so that
/// `("a", "bc")` and `("ab", "c")` cannot collide.
pub fn shard_for(tenant: &TenantId, stream: &StreamName, shard_count: u32) -> ShardId {
    assert!(shard_count > 0, "shard_count must be positive");
    let mut buf = Vec::with_capacity(tenant.0.len() + stream.0.len() + 1);
    buf.extend_from_slice(tenant.0.as_bytes());
    buf.push(0);
    buf.extend_from_slice(stream.0.as_bytes());
    (xxh3_64(&buf) % u64::from(shard_count)) as ShardId
}

/// Weighted rendezvous score for one `(shard, node)` pair.
///
/// Higher is better. The `weight / -ln(u)` form gives the property that removing
/// a node only moves that node's shards, while a node's share is proportional to
/// its weight.
pub fn weighted_rendezvous(shard: ShardId, node: &NodeId, weight: f64) -> f64 {
    debug_assert!(weight > 0.0, "weight must be positive");
    // 52 mantissa bits keep the value strictly inside (0, 1) and away from 1.
    let mut buf = [0u8; 8];
    buf.copy_from_slice(&(u64::from(shard) << 8).to_be_bytes());
    let hash = xxh3_64(&[&buf[..], node.0.as_bytes()].concat());
    let u = ((hash >> 12) as f64 + 0.5) / ((1u64 << 52) as f64);
    weight / -u.ln()
}
