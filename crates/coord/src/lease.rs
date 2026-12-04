//! Node leases stored at `nodes/<node>/lease`.
//!
//! A node creates its lease once with [`ObjectStore::put_if_absent`] and then
//! rewrites it every [`HEARTBEAT_INTERVAL_MS`] with `counter + 1` using
//! [`ObjectStore::put_if_match`]. The compare-and-swap is a freshness check: a
//! renewal that reads another incarnation in the key is fenced and must not
//! write.
//!
//! `written_at_ms` is informational only. Staleness is decided by each observer
//! from its own monotonic clock and changes in `counter`; see
//! [`crate::staleness`].

use std::sync::Arc;

use aggbalancer_core::{Clock, Incarnation, NodeId, ObjectStore, PutOutcome};
use serde::{Deserialize, Serialize};

use crate::error::{CoordError, Result};

/// How often a node should rewrite its lease.
pub const HEARTBEAT_INTERVAL_MS: u64 = 3_000;

/// Maximum compare-and-swap attempts for one lease renewal.
pub const MAX_LEASE_CAS_ATTEMPTS: u32 = 8;

/// Object key for a node lease.
#[must_use]
pub fn lease_key(node: &NodeId) -> String {
    format!("nodes/{node}/lease")
}

/// The body of `nodes/<node>/lease`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Lease {
    pub node: NodeId,
    pub address: String,
    pub incarnation: Incarnation,
    /// Increases by one on every heartbeat.
    pub counter: u64,
    /// Wall-clock write time in milliseconds since the Unix epoch.
    ///
    /// Informational only. Never compare this across machines for safety.
    pub written_at_ms: u64,
}

impl Lease {
    /// Key this lease is stored under.
    #[must_use]
    pub fn key(&self) -> String {
        lease_key(&self.node)
    }
}

/// Create, renew and read node leases.
#[derive(Clone)]
pub struct LeaseStore {
    store: Arc<dyn ObjectStore>,
    clock: Arc<dyn Clock>,
}

/// Alias matching the plural name used in the architecture document.
pub type Leases = LeaseStore;

impl LeaseStore {
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>, clock: Arc<dyn Clock>) -> Self {
        Self { store, clock }
    }

    /// Reads the current lease for `node`.
    ///
    /// Returns `Ok(None)` if the object is absent. Malformed documents are
    /// reported as [`CoordError::Malformed`], never as a panic.
    pub async fn read(&self, node: &NodeId) -> Result<Option<Lease>> {
        let key = lease_key(node);
        let Some(object) = self.store.get(&key).await? else {
            return Ok(None);
        };
        decode_lease(&key, &object.data).map(Some)
    }

    /// Creates the first lease with `put_if_absent`.
    ///
    /// The first heartbeat has counter `1`. Returns [`CoordError::LeaseExists`]
    /// if the key is already present; a restarted node must decide explicitly
    /// how to take over its own stale lease.
    pub async fn create(
        &self,
        node: &NodeId,
        address: impl Into<String>,
        incarnation: Incarnation,
    ) -> Result<Lease> {
        let lease = Lease {
            node: node.clone(),
            address: address.into(),
            incarnation,
            counter: 1,
            written_at_ms: self.clock.wall_millis(),
        };
        let body = serde_json::to_vec(&lease)?;
        match self.store.put_if_absent(&lease_key(node), body).await? {
            PutOutcome::Stored(_) => Ok(lease),
            PutOutcome::PreconditionFailed => Err(CoordError::LeaseExists(node.clone())),
        }
    }

    /// Renews an existing lease with `put_if_match`.
    ///
    /// The current object is read first so that the increment is based on the
    /// stored counter and so that the stored incarnation can be checked before
    /// writing. A different stored node or incarnation yields
    /// [`CoordError::Fenced`].
    pub async fn renew(
        &self,
        node: &NodeId,
        address: impl Into<String>,
        incarnation: Incarnation,
    ) -> Result<Lease> {
        let key = lease_key(node);
        let address = address.into();
        for _ in 0..MAX_LEASE_CAS_ATTEMPTS {
            let Some(object) = self.store.get(&key).await? else {
                return Err(CoordError::LeaseNotFound(node.clone()));
            };
            let current = decode_lease(&key, &object.data)?;
            ensure_fence(&current, node, incarnation)?;

            let next = Lease {
                node: current.node,
                address: address.clone(),
                incarnation,
                counter: current.counter.saturating_add(1),
                written_at_ms: self.clock.wall_millis(),
            };
            let body = serde_json::to_vec(&next)?;
            match self
                .store
                .put_if_match(&key, body, &object.meta.etag)
                .await?
            {
                PutOutcome::Stored(_) => return Ok(next),
                PutOutcome::PreconditionFailed => continue,
            }
        }
        Err(CoordError::LeaseContention {
            node: node.clone(),
            attempts: MAX_LEASE_CAS_ATTEMPTS,
        })
    }
}

pub(crate) fn decode_lease(key: &str, data: &[u8]) -> Result<Lease> {
    serde_json::from_slice(data).map_err(|source| CoordError::Malformed {
        key: key.to_owned(),
        source,
    })
}

/// Rejects a write when the stored lease belongs to another writer.
pub(crate) fn ensure_fence(
    current: &Lease,
    expected_node: &NodeId,
    expected_incarnation: Incarnation,
) -> Result<()> {
    if current.node != *expected_node || current.incarnation != expected_incarnation {
        return Err(crate::error::Fenced {
            stored_node: current.node.clone(),
            stored_incarnation: current.incarnation,
            attempted_node: expected_node.clone(),
            attempted_incarnation: expected_incarnation,
        }
        .into());
    }
    Ok(())
}
