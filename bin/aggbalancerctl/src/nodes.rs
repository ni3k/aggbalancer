//! Operator-controlled node membership.
//!
//! Nodes never add themselves to the ring. An operator (or an autoscaler
//! acting through this CLI) explicitly registers a node after its daemon has
//! started and published a lease. Removal is equally explicit and refuses to
//! strand shards.

use std::sync::Arc;

use aggbalancer_coord::{CoordError, LeaseStore, RingStore};
use aggbalancer_core::{
    Clock, Epoch, Incarnation, Member, MemberState, NodeId, ObjectStore, RingDocument, SystemClock,
};
use aggbalancer_manifest::{MANIFESTS_PREFIX, ManifestState, decode_manifest, parse_manifest_key};

use crate::{CliError, coord_error, require_ring};

/// How old a node lease may be before `node add` refuses it.
///
/// This is an operator convenience check, not a correctness boundary. Leases
/// are renewed every 3s and considered stale after 10s; 30s leaves room for a
/// clock skew between the operator and the node.
pub const MAX_JOIN_LEASE_AGE_MS: u64 = 30_000;

/// Result of `node add`.
#[derive(Clone, Debug, PartialEq)]
pub struct NodeAddOutcome {
    /// Ring version before the CAS.
    pub old_version: u64,
    /// Ring version after the CAS.
    pub new_version: u64,
    /// Member that was added.
    pub member: Member,
}

/// Result of `node remove`.
#[derive(Clone, Debug, PartialEq)]
pub struct NodeRemoveOutcome {
    /// Ring version before the CAS.
    pub old_version: u64,
    /// Ring version after the CAS.
    pub new_version: u64,
    /// Removed member.
    pub member: Member,
}

/// Adds a node to the ring after checking that it is actually running.
///
/// `force` bypasses the lease checks for controlled bootstrap or tests. Normal
/// operation should let the daemon start, publish a lease, and then call this
/// function.
pub async fn node_add(
    store: Arc<dyn ObjectStore>,
    init: bool,
    node: NodeId,
    address: String,
    weight: f64,
    force: bool,
) -> Result<String, CliError> {
    let outcome = node_add_with_options(store, init, node, address, weight, force).await?;
    Ok(format!(
        "ring version: {} -> {}\nnode {}: active, weight {}, address {}, incarnation {}\n",
        outcome.old_version,
        outcome.new_version,
        outcome.member.id,
        outcome.member.weight,
        outcome.member.address,
        outcome.member.incarnation.0
    ))
}

/// Same as [`node_add`] but returns the structured outcome.
pub async fn node_add_with_options(
    store: Arc<dyn ObjectStore>,
    init: bool,
    node: NodeId,
    address: String,
    weight: f64,
    force: bool,
) -> Result<NodeAddOutcome, CliError> {
    if node.0.trim().is_empty() {
        return Err(CliError::Operation("node id must not be empty".to_owned()));
    }
    if address.trim().is_empty() {
        return Err(CliError::Operation(
            "node address must not be empty".to_owned(),
        ));
    }
    if !weight.is_finite() || weight <= 0.0 {
        return Err(CliError::Operation(format!(
            "weight must be finite and positive, got {weight}"
        )));
    }

    let ring = RingStore::new(Arc::clone(&store));
    let _ = require_ring(&ring, init).await?;
    let incarnation = join_incarnation(&store, &node, force).await?;

    let member = Member {
        id: node.clone(),
        address,
        weight,
        state: MemberState::Active,
        incarnation,
    };
    let member_for_transform = member.clone();
    let updated = ring
        .update(move |current| {
            if current.member(&member_for_transform.id).is_some() {
                return Err(CoordError::InvalidRing(format!(
                    "node \"{}\" is already in the ring",
                    member_for_transform.id
                )));
            }
            let mut next = current.clone();
            next.version = Epoch(
                current
                    .version
                    .0
                    .checked_add(1)
                    .ok_or(CoordError::RingVersionOverflow)?,
            );
            next.members.push(member_for_transform.clone());
            Ok(next)
        })
        .await
        .map_err(|error| coord_error("adding node", error))?;

    Ok(NodeAddOutcome {
        old_version: updated.version.0.saturating_sub(1),
        new_version: updated.version.0,
        member,
    })
}

/// Removes a node from the ring.
///
/// The node must be `Draining` or `Dead`; an active node must be drained
/// first. A draining node must own no manifests, and removal is refused while
/// rules or pins still reference the node, because removing it would make
/// placement invalid.
pub async fn node_remove(
    store: Arc<dyn ObjectStore>,
    init: bool,
    node: NodeId,
) -> Result<String, CliError> {
    let outcome = node_remove_with_options(store, init, node).await?;
    Ok(format!(
        "ring version: {} -> {}\nnode {}: removed (state was {})\n",
        outcome.old_version,
        outcome.new_version,
        outcome.member.id,
        state_name(outcome.member.state)
    ))
}

/// Same as [`node_remove`] but returns the structured outcome.
pub async fn node_remove_with_options(
    store: Arc<dyn ObjectStore>,
    init: bool,
    node: NodeId,
) -> Result<NodeRemoveOutcome, CliError> {
    if node.0.trim().is_empty() {
        return Err(CliError::Operation("node id must not be empty".to_owned()));
    }

    let ring = RingStore::new(store.clone());
    let document = require_ring(&ring, init).await?;
    let member = document
        .member(&node)
        .cloned()
        .ok_or_else(|| CliError::Operation(format!("unknown node \"{node}\"")))?;

    match member.state {
        MemberState::Active => {
            return Err(CliError::Operation(format!(
                "node {node} is active; run `aggbalancerctl node drain {node}` first"
            )));
        }
        MemberState::Draining => {
            let owned = owned_shards(&store, &node).await?;
            if !owned.is_empty() {
                return Err(CliError::Operation(format!(
                    "node {node} still owns {} shard(s) (for example {}); wait for the \
                     handover to finish",
                    owned.len(),
                    owned
                        .iter()
                        .take(5)
                        .map(u32::to_string)
                        .collect::<Vec<_>>()
                        .join(", ")
                )));
            }
        }
        MemberState::Dead => {}
    }

    let references = node_references(&document, &node);
    if !references.is_empty() {
        return Err(CliError::Operation(format!(
            "node {node} is still referenced by {}; update the rules/pins before removing it",
            references.join(", ")
        )));
    }

    let node_for_transform = node.clone();
    let updated = ring
        .update(move |current| {
            let Some(member) = current.member(&node_for_transform) else {
                return Err(CoordError::InvalidRing(format!(
                    "unknown node \"{node_for_transform}\""
                )));
            };
            if member.state == MemberState::Active {
                return Err(CoordError::InvalidRing(format!(
                    "node {node_for_transform} is active; drain it first"
                )));
            }
            let mut next = current.clone();
            next.version = Epoch(
                current
                    .version
                    .0
                    .checked_add(1)
                    .ok_or(CoordError::RingVersionOverflow)?,
            );
            next.members
                .retain(|member| member.id != node_for_transform);
            // Overrides aimed at a removed node are dead weight and would
            // otherwise be ignored by placement; drop them for clarity.
            next.overrides
                .retain(|_, target| target != &node_for_transform);
            Ok(next)
        })
        .await
        .map_err(|error| coord_error("removing node", error))?;

    Ok(NodeRemoveOutcome {
        old_version: updated.version.0.saturating_sub(1),
        new_version: updated.version.0,
        member,
    })
}

async fn join_incarnation(
    store: &Arc<dyn ObjectStore>,
    node: &NodeId,
    force: bool,
) -> Result<Incarnation, CliError> {
    let leases = LeaseStore::new(Arc::clone(store), Arc::new(SystemClock));
    let lease = leases
        .read(node)
        .await
        .map_err(|error| coord_error("reading node lease", error))?;

    let Some(lease) = lease else {
        if force {
            return Ok(Incarnation(0));
        }
        return Err(CliError::Operation(format!(
            "no lease for node {node}; start the daemon first so it can publish a \
             lease, or pass --force for a deliberate pre-registration"
        )));
    };

    if lease.node != *node {
        return Err(CliError::Operation(format!(
            "lease at {} names node {}, not {node}",
            node, lease.node
        )));
    }

    if !force {
        let now = SystemClock.wall_millis();
        let age = now.saturating_sub(lease.written_at_ms);
        if age > MAX_JOIN_LEASE_AGE_MS {
            return Err(CliError::Operation(format!(
                "lease for node {node} is {age} ms old (limit {MAX_JOIN_LEASE_AGE_MS} ms); \
                 check that the daemon is running, or pass --force"
            )));
        }
    }

    Ok(lease.incarnation)
}

async fn owned_shards(store: &Arc<dyn ObjectStore>, node: &NodeId) -> Result<Vec<u32>, CliError> {
    let mut owned = Vec::new();
    let objects = store
        .list(MANIFESTS_PREFIX)
        .await
        .map_err(|error| CliError::Operation(format!("listing shard manifests: {error}")))?;

    for meta in objects {
        if parse_manifest_key(&meta.key).is_none() {
            continue;
        }
        let Some(object) = store
            .get(&meta.key)
            .await
            .map_err(|error| CliError::Operation(format!("reading {}: {error}", meta.key)))?
        else {
            continue;
        };
        let manifest = decode_manifest(&meta.key, &object.data)
            .map_err(|error| CliError::Operation(format!("parsing {}: {error}", meta.key)))?;
        if manifest.state == ManifestState::Owned && &manifest.owner == node {
            owned.push(manifest.shard);
        }
    }

    owned.sort_unstable();
    owned.dedup();
    Ok(owned)
}

fn node_references(document: &RingDocument, node: &NodeId) -> Vec<String> {
    let mut references = Vec::new();

    for (index, rule) in document.rules.iter().enumerate() {
        if rule.matcher.node.as_ref() == Some(node) {
            references.push(format!("rules[{index}].match.node"));
        }
        if let Some(pin) = &rule.pin
            && pin.nodes.contains(node)
        {
            references.push(format!("rules[{index}].pin.nodes"));
        }
    }

    let pinned_shards = document
        .shard_pins
        .iter()
        .filter(|(_, nodes)| nodes.contains(node))
        .count();
    if pinned_shards > 0 {
        references.push(format!("shard_pins for {pinned_shards} shard(s)"));
    }

    references
}

fn state_name(state: MemberState) -> &'static str {
    match state {
        MemberState::Active => "active",
        MemberState::Draining => "draining",
        MemberState::Dead => "dead",
    }
}
