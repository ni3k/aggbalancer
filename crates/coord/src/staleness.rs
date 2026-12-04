//! Per-observer node staleness.
//!
//! Correctness never depends on comparing wall clocks between machines. A
//! [`StalenessTracker`] is fed the observer's own monotonic time and decides that
//! a node is stale when its lease `counter` (and incarnation) has not changed for
//! [`STALE_AFTER_MS`].
//!
//! The tracker cannot judge a lease it has never seen: its timer starts on the
//! first observation. In practice every node polls the leases it cares about, so
//! detection is bounded by the heartbeat interval plus the timeout. A slow or
//! paused observer notices deaths later, but that only affects failover latency,
//! never the safety of writes (which is enforced by fencing).

use std::collections::HashMap;

use aggbalancer_core::{Incarnation, NodeId};

use crate::lease::Lease;

/// A node is declared dead after this long without a counter change.
pub const STALE_AFTER_MS: u64 = 10_000;

/// Alias with an explicit "default" name for callers that want to be clear.
pub const DEFAULT_STALE_AFTER_MS: u64 = STALE_AFTER_MS;

/// Result of feeding a lease to a [`StalenessTracker`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Liveness {
    Alive,
    /// The timeout elapsed with no counter or incarnation change. This is the
    /// tracker's "declare dead" result.
    Stale,
}

#[derive(Clone, Debug)]
struct Observation {
    incarnation: Incarnation,
    counter: u64,
    last_change_ms: u64,
}

/// Tracks lease freshness for one observer.
///
/// Time is supplied by the caller as monotonic milliseconds. Wall-clock jumps
/// therefore have no effect.
#[derive(Clone, Debug)]
pub struct StalenessTracker {
    timeout_ms: u64,
    nodes: HashMap<NodeId, Observation>,
}

impl Default for StalenessTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl StalenessTracker {
    /// Uses the production [`STALE_AFTER_MS`] timeout.
    #[must_use]
    pub fn new() -> Self {
        Self::with_timeout(STALE_AFTER_MS)
    }

    /// Uses a custom timeout. Tests use a short value to make boundaries cheap
    /// to exercise; production uses [`new`](Self::new).
    #[must_use]
    pub fn with_timeout(timeout_ms: u64) -> Self {
        Self {
            timeout_ms,
            nodes: HashMap::new(),
        }
    }

    #[must_use]
    pub fn timeout_ms(&self) -> u64 {
        self.timeout_ms
    }

    /// Records an observation and reports whether the node is still live.
    ///
    /// A changed counter or incarnation is liveness and restarts the timeout.
    /// Otherwise the node becomes [`Liveness::Stale`] as soon as
    /// `now - last_change >= timeout`. The boundary itself is stale ("exactly at
    /// 10s"), not one millisecond later.
    pub fn observe(&mut self, lease: &Lease, now_monotonic_ms: u64) -> Liveness {
        match self.nodes.get_mut(&lease.node) {
            None => {
                self.nodes.insert(
                    lease.node.clone(),
                    Observation {
                        incarnation: lease.incarnation,
                        counter: lease.counter,
                        last_change_ms: now_monotonic_ms,
                    },
                );
                Liveness::Alive
            }
            Some(seen) => {
                if seen.incarnation != lease.incarnation || seen.counter != lease.counter {
                    seen.incarnation = lease.incarnation;
                    seen.counter = lease.counter;
                    seen.last_change_ms = now_monotonic_ms;
                    Liveness::Alive
                } else if now_monotonic_ms.saturating_sub(seen.last_change_ms) >= self.timeout_ms {
                    Liveness::Stale
                } else {
                    Liveness::Alive
                }
            }
        }
    }

    /// Whether a node already observed by this tracker is stale at `now`.
    #[must_use]
    pub fn is_stale(&self, node: &NodeId, now_monotonic_ms: u64) -> bool {
        self.nodes.get(node).is_some_and(|seen| {
            now_monotonic_ms.saturating_sub(seen.last_change_ms) >= self.timeout_ms
        })
    }

    /// Monotonic time of the last counter/incarnation change for `node`.
    #[must_use]
    pub fn last_change_ms(&self, node: &NodeId) -> Option<u64> {
        self.nodes.get(node).map(|seen| seen.last_change_ms)
    }

    /// Forgets an observation. Returns whether it existed.
    pub fn forget(&mut self, node: &NodeId) -> bool {
        self.nodes.remove(node).is_some()
    }

    /// Every observed node currently considered stale, sorted by id.
    ///
    /// This only reports nodes the tracker has seen; it does not discover leases
    /// by itself.
    #[must_use]
    pub fn stale_nodes(&self, now_monotonic_ms: u64) -> Vec<NodeId> {
        let mut nodes: Vec<NodeId> = self
            .nodes
            .iter()
            .filter(|(_, seen)| {
                now_monotonic_ms.saturating_sub(seen.last_change_ms) >= self.timeout_ms
            })
            .map(|(node, _)| node.clone())
            .collect();
        nodes.sort();
        nodes
    }
}
