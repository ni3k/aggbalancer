//! Fenced snapshot commits.

use aggbalancer_core::{Incarnation, NodeId, ObjectStore, ShardId};
use aggbalancer_manifest::{Manifest, ManifestStore, SnapshotPointer};

use crate::error::SnapshotError;

/// Commit a snapshot pointer as the current owner.
///
/// This is a thin, typed wrapper around
/// [`ManifestStore::commit_snapshot`]. The writer must still own `shard` at
/// `expected_epoch`; a slower or stale writer receives
/// [`SnapshotError::Manifest`] containing [`aggbalancer_manifest::ManifestError::Fenced`].
/// A concurrent commit that lost the compare-and-swap receives `LostRace`.
pub async fn commit_snapshot<S: ObjectStore>(
    manifests: &ManifestStore<S>,
    shard: ShardId,
    owner: impl Into<NodeId>,
    incarnation: impl Into<Incarnation>,
    expected_epoch: u64,
    pointer: SnapshotPointer,
) -> Result<Manifest, SnapshotError> {
    let manifest = manifests
        .commit_snapshot(shard, owner, incarnation, expected_epoch, pointer)
        .await?;
    Ok(manifest)
}
