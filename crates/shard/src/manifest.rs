//! Shard manifests and writer fencing (`shards/<shard>/manifest`).
//!
//! A manifest is the single source of truth for who may write a shard. Every
//! ownership change is a compare-and-swap on the manifest object and raises the
//! manifest epoch by exactly one. The layout is specified in
//! `docs/bucket-layout.md`; the safety argument is in section 6 of
//! `docs/architecture.md`.
//!
//! # Claiming and takeover
//!
//! [`ManifestStore::claim`] creates a manifest with epoch 1 when the object is
//! absent, otherwise it swaps the current object for one with `state = owned`,
//! the new owner/incarnation and `epoch + 1`. It performs a single attempt:
//! when two racers read the same version, exactly one `put_if_absent` or
//! `put_if_match` wins and the other gets [`ManifestError::LostRace`]. Callers
//! may retry; every retry observes the winning epoch.
//!
//! [`ManifestStore::takeover`] follows the documented failover order: read the
//! previous manifest, seal the previous owner's WAL at the next sequence, then
//! claim the shard. The previous manifest is returned so the caller can recover
//! the snapshot and replay position.
//!
//! # Fencing a writer
//!
//! A serving writer holds the epoch it was granted in a [`Fence`] (or a
//! [`FenceGuard`], which pairs the fence with a store). Before serving or
//! uploading it calls [`Fence::check`]. The check re-reads the manifest and
//! reports [`ManifestError::Fenced`] when the owner, incarnation or epoch
//! changed, or when the manifest is no longer `owned`.
//!
//! Sealing is the second half of the fence. A new owner writes a zero-byte
//! `wal/<node>/<incarnation>/<next_seq:020>.seal` with `put_if_absent` before
//! replaying the old owner's log, plus a valid empty WAL object at the exact
//! upload key so the uploader's suffix-free key genuinely collides. An old
//! writer that uploads at that sequence sees its `put_if_absent` fail, and
//! [`Fence::upload_collision`] turns that collision into the same
//! [`ManifestError::Fenced`] value.
//!
//! # Errors
//!
//! Decoding never panics: malformed JSON, a missing object, a wrong shard and
//! an invalid state are all typed [`ManifestError`] values.

use std::time::{SystemTime, UNIX_EPOCH};

use aggbalancer_core::{Incarnation, NodeId, ObjectStore, PutOutcome, ShardId, StoreError};
use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Prefix shared by every shard manifest.
pub const MANIFESTS_PREFIX: &str = "shards/";

/// Final path component of a shard manifest.
pub const MANIFEST_NAME: &str = "manifest";

/// Lifecycle state stored in a manifest.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ManifestState {
    /// One node/incarnation owns the shard and may write.
    Owned,
    /// The owner handed the shard off cleanly; no replay is required.
    Released,
    /// The shard is fenced while a new owner recovers it.
    Sealed,
}

/// Pointer to the snapshot a manifest exposes.
///
/// The snapshot blob is written first; it becomes visible only when a
/// compare-and-swap commits this pointer into the manifest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SnapshotPointer {
    /// Full object key, `shards/<shard>/snap/<epoch>-<n>`.
    pub key: String,
    /// Highest WAL sequence for the shard that the snapshot fully covers.
    pub covered_seq: u64,
    /// Highest WAL byte offset that the snapshot covers.
    pub covered_offset: u64,
}

/// The body of `shards/<shard>/manifest`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    /// Shard this manifest controls.
    pub shard: ShardId,
    /// Ownership epoch. Every successful claim, release or snapshot commit
    /// raises it by exactly one; it never decreases.
    pub epoch: u64,
    /// Node currently associated with the shard.
    pub owner: NodeId,
    /// Writer incarnation of [`Manifest::owner`].
    pub incarnation: Incarnation,
    /// Ownership state.
    pub state: ManifestState,
    /// Latest committed snapshot, if one exists.
    #[serde(default)]
    pub snapshot: Option<SnapshotPointer>,
    /// Wall-clock release time in milliseconds since the Unix epoch.
    ///
    /// Informational only, if present. Safety comes from the epoch and the
    /// state, never from comparing remote clocks.
    #[serde(default)]
    pub released_at_ms: Option<u64>,
}

impl Manifest {
    /// True when `node`/`incarnation` is the current owner and the shard is
    /// still `owned`.
    #[must_use]
    pub fn is_owned_by(&self, node: &NodeId, incarnation: Incarnation) -> bool {
        self.state == ManifestState::Owned && self.owner == *node && self.incarnation == incarnation
    }

    /// Snapshot the ownership coordinate into a [`Fence`].
    #[must_use]
    pub fn fence(&self) -> Fence {
        Fence::from_manifest(self)
    }
}

/// Key of one shard manifest.
#[must_use]
pub fn manifest_key(shard: ShardId) -> String {
    format!("{MANIFESTS_PREFIX}{shard}/{MANIFEST_NAME}")
}

/// Parse a manifest key into its shard id.
///
/// Returns `None` for anything that is not exactly `shards/<u32>/manifest`.
#[must_use]
pub fn parse_manifest_key(key: &str) -> Option<ShardId> {
    let rest = key.strip_prefix(MANIFESTS_PREFIX)?;
    let shard = rest.strip_suffix(&format!("/{MANIFEST_NAME}"))?;
    if shard.is_empty() || shard.contains('/') {
        return None;
    }
    shard.parse().ok()
}

/// Key of a WAL seal for one node incarnation at `next_seq`.
///
/// The seal occupies the sequence number a zombie writer would use next, so a
/// `put_if_absent` upload at that sequence collides.
#[must_use]
pub fn seal_key(node: &NodeId, incarnation: Incarnation, next_seq: u64) -> String {
    format!("wal/{node}/{}/{next_seq:020}.seal", incarnation.0)
}

/// Key the real WAL uploader would use for `next_seq`.
///
/// This is private because the WAL crate owns the public helper; the seal needs
/// the same spelling so its sequence barrier collides with a zombie upload.
fn wal_sequence_key(node: &NodeId, incarnation: Incarnation, next_seq: u64) -> String {
    format!("wal/{node}/{}/{next_seq:020}", incarnation.0)
}

/// A valid uploaded WAL object with no blocks, used as a sequence barrier.
///
/// The uploader ignores the `.seal` suffix, so the documented seal marker
/// alone cannot collide with its object key. This 40-byte object is the encoded
/// empty WAL object (header, empty footer and trailer); a reader opens it and
/// sees no records.
fn empty_wal_object() -> Vec<u8> {
    let mut out = Vec::with_capacity(40);
    out.extend_from_slice(b"AGGBWAL1"); // magic
    out.extend_from_slice(&1u16.to_le_bytes()); // version
    out.extend_from_slice(&0u16.to_le_bytes()); // flags
    out.extend_from_slice(&0u32.to_le_bytes()); // block_count
    out.extend_from_slice(&0u32.to_le_bytes()); // footer_crc32c (empty)
    out.extend_from_slice(&0u32.to_le_bytes()); // footer_len
    out.extend_from_slice(&16u64.to_le_bytes()); // footer_offset
    out.extend_from_slice(b"AGGBWAL1"); // trailer magic
    out
}

/// Encode a manifest as canonical JSON.
///
/// Invalid metadata (epoch 0, empty owner, empty snapshot key) is rejected
/// before any bytes are produced.
pub fn encode_manifest(manifest: &Manifest) -> Result<Vec<u8>, ManifestError> {
    validate_manifest("", manifest)?;
    serde_json::to_vec(manifest).map_err(|source| ManifestError::Encode { source })
}

/// Decode a manifest from JSON.
///
/// `key` is used for diagnostics and, when it is a valid manifest key, to
/// reject a document that names a different shard.
pub fn decode_manifest(key: &str, data: &[u8]) -> Result<Manifest, ManifestError> {
    let manifest: Manifest = match serde_json::from_slice(data) {
        Ok(manifest) => manifest,
        Err(source) => {
            return Err(match source.classify() {
                serde_json::error::Category::Syntax | serde_json::error::Category::Eof => {
                    ManifestError::BadJson {
                        key: key.to_owned(),
                        source,
                    }
                }
                _ => ManifestError::BadSchema {
                    key: key.to_owned(),
                    message: source.to_string(),
                },
            });
        }
    };
    validate_manifest(key, &manifest)?;
    Ok(manifest)
}

fn validate_manifest(key: &str, manifest: &Manifest) -> Result<(), ManifestError> {
    let fail = |message: String| ManifestError::BadSchema {
        key: key.to_owned(),
        message,
    };

    if manifest.epoch == 0 {
        return Err(fail("epoch must be at least 1".to_owned()));
    }
    if manifest.owner.as_ref().is_empty() {
        return Err(fail("owner must not be empty".to_owned()));
    }
    if let Some(parsed) = parse_manifest_key(key)
        && parsed != manifest.shard
    {
        return Err(fail(format!(
            "manifest shard {} disagrees with key shard {parsed}",
            manifest.shard
        )));
    }
    if let Some(snapshot) = &manifest.snapshot
        && snapshot.key.is_empty()
    {
        return Err(fail("snapshot key must not be empty".to_owned()));
    }
    Ok(())
}

/// A writer was fenced: the shard is owned by another coordinate, its epoch
/// moved, it was released/sealed, or an upload collided with a seal.
#[derive(Clone, Debug, PartialEq, Eq, Error)]
#[error(
    "fenced shard {shard}: expected owner {expected_owner} incarnation \
     {expected_incarnation:?} epoch {expected_epoch}; current manifest \
     {current:?}; colliding object {object:?}"
)]
pub struct Fenced {
    /// Shard being written.
    pub shard: ShardId,
    /// Owner the writer thought it was.
    pub expected_owner: NodeId,
    /// Incarnation the writer thought it was.
    pub expected_incarnation: Incarnation,
    /// Manifest epoch the writer was granted.
    pub expected_epoch: u64,
    /// Current manifest, if one could still be read (boxed to keep the error small).
    pub current: Option<Box<Manifest>>,
    /// Upload key that collided with a seal, when the fence came from an upload.
    pub object: Option<String>,
}

/// The ownership coordinate a writer was granted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Fence {
    /// Shard being written.
    pub shard: ShardId,
    /// Node that was granted the shard.
    pub owner: NodeId,
    /// Incarnation that was granted the shard.
    pub incarnation: Incarnation,
    /// Manifest epoch held by the writer.
    pub epoch: u64,
}

impl Fence {
    /// Build a fence from its coordinate.
    #[must_use]
    pub fn new(
        shard: ShardId,
        owner: impl Into<NodeId>,
        incarnation: impl Into<Incarnation>,
        epoch: u64,
    ) -> Self {
        Self {
            shard,
            owner: owner.into(),
            incarnation: incarnation.into(),
            epoch,
        }
    }

    /// Build a fence from a manifest the caller was granted.
    #[must_use]
    pub fn from_manifest(manifest: &Manifest) -> Self {
        Self {
            shard: manifest.shard,
            owner: manifest.owner.clone(),
            incarnation: manifest.incarnation,
            epoch: manifest.epoch,
        }
    }

    /// True when `manifest` still matches this fence and is `owned`.
    #[must_use]
    pub fn matches(&self, manifest: &Manifest) -> bool {
        manifest.shard == self.shard
            && manifest.epoch == self.epoch
            && manifest.owner == self.owner
            && manifest.incarnation == self.incarnation
            && manifest.state == ManifestState::Owned
    }

    /// Construct the typed fence error for this coordinate and current state.
    #[must_use]
    pub fn fenced(&self, current: Option<Manifest>) -> Fenced {
        Fenced {
            shard: self.shard,
            expected_owner: self.owner.clone(),
            expected_incarnation: self.incarnation,
            expected_epoch: self.epoch,
            current: current.map(Box::new),
            object: None,
        }
    }

    /// Map a failed `put_if_absent` upload at a seal sequence to [`Fenced`].
    ///
    /// The uploader only reports a collision, not the manifest it was racing;
    /// the fence still carries the shard/epoch that was granted so the caller
    /// can stop serving and restart as a new incarnation.
    #[must_use]
    pub fn upload_collision(&self, object_key: impl Into<String>) -> ManifestError {
        ManifestError::Fenced(Fenced {
            shard: self.shard,
            expected_owner: self.owner.clone(),
            expected_incarnation: self.incarnation,
            expected_epoch: self.epoch,
            current: None,
            object: Some(object_key.into()),
        })
    }

    /// Re-read the manifest and verify this writer may still serve.
    ///
    /// A missing manifest, a changed owner/incarnation/epoch, or a
    /// released/sealed manifest is [`ManifestError::Fenced`]. Malformed bytes
    /// are reported as a schema error, never as a panic.
    pub async fn check<S: ObjectStore + ?Sized>(&self, store: &S) -> Result<(), ManifestError> {
        let key = manifest_key(self.shard);
        let current = match store.get(&key).await? {
            Some(object) => Some(decode_manifest(&key, &object.data)?),
            None => None,
        };
        if current
            .as_ref()
            .is_some_and(|manifest| self.matches(manifest))
        {
            return Ok(());
        }
        Err(self.fenced(current).into())
    }
}

/// Free-function form of [`Fence::upload_collision`].
#[must_use]
pub fn map_upload_collision(fence: &Fence, object_key: impl Into<String>) -> ManifestError {
    fence.upload_collision(object_key)
}

/// A fence paired with the store it checks against.
///
/// This is the convenient handle for a serving shard: it keeps both the
/// granted epoch and the store, so [`FenceGuard::check`] is one call.
#[derive(Clone, Debug)]
pub struct FenceGuard<S> {
    store: S,
    fence: Fence,
}

impl<S> FenceGuard<S> {
    /// Pair a store with an already granted fence.
    pub const fn new(store: S, fence: Fence) -> Self {
        Self { store, fence }
    }

    /// Pair a store with the coordinate of a manifest returned by `claim`.
    pub fn from_manifest(store: S, manifest: &Manifest) -> Self {
        Self::new(store, Fence::from_manifest(manifest))
    }

    /// The granted coordinate.
    pub const fn fence(&self) -> &Fence {
        &self.fence
    }

    /// The granted manifest epoch.
    pub const fn epoch(&self) -> u64 {
        self.fence.epoch
    }

    /// Borrow the underlying store.
    pub const fn store(&self) -> &S {
        &self.store
    }

    /// Consume the guard and return its parts.
    pub fn into_parts(self) -> (S, Fence) {
        (self.store, self.fence)
    }
}

impl<S: ObjectStore> FenceGuard<S> {
    /// Re-read the manifest and verify this writer may still serve.
    pub async fn check(&self) -> Result<(), ManifestError> {
        self.fence.check(&self.store).await
    }
}

/// Result of writing a WAL seal.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SealOutcome {
    /// This call wrote the seal.
    Sealed,
    /// The seal (or any object at that sequence) already existed.
    AlreadySealed,
}

/// Result of [`ManifestStore::takeover`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Takeover {
    /// Manifest that was current before the takeover, for recovery.
    pub previous: Option<Manifest>,
    /// Seal outcome for the previous owner's WAL, if there was an owner.
    pub seal: Option<SealOutcome>,
    /// Newly claimed manifest.
    pub manifest: Manifest,
}

impl Takeover {
    /// The epoch the new owner was granted.
    #[must_use]
    pub const fn epoch(&self) -> u64 {
        self.manifest.epoch
    }

    /// Snapshot pointer from the previous manifest, if any.
    #[must_use]
    pub fn snapshot(&self) -> Option<&SnapshotPointer> {
        self.previous
            .as_ref()
            .and_then(|manifest| manifest.snapshot.as_ref())
    }
}

/// Typed failures from manifest and fencing operations.
#[derive(Debug, Error)]
pub enum ManifestError {
    /// The underlying object store failed.
    #[error("object store: {0}")]
    Store(#[from] StoreError),

    /// No manifest exists for the shard.
    #[error("manifest not found for shard {0}")]
    NotFound(ShardId),

    /// The manifest is not valid JSON.
    #[error("invalid manifest JSON at {key}: {source}")]
    BadJson {
        /// Object key being decoded.
        key: String,
        /// Underlying serde error.
        #[source]
        source: serde_json::Error,
    },

    /// The manifest is JSON but does not match the manifest schema.
    #[error("invalid manifest at {key}: {message}")]
    BadSchema {
        /// Object key being decoded.
        key: String,
        /// What was wrong.
        message: String,
    },

    /// The manifest could not be encoded.
    #[error("could not encode manifest: {source}")]
    Encode {
        /// Underlying serde error.
        #[source]
        source: serde_json::Error,
    },

    /// Another writer won the compare-and-swap. Retry from a fresh read.
    #[error(
        "lost race on shard {shard}: expected epoch {expected_epoch:?}, \
         attempted epoch {attempted_epoch}"
    )]
    LostRace {
        /// Shard that was being claimed or updated.
        shard: ShardId,
        /// Epoch the loser read, or `None` when both racers saw no manifest.
        expected_epoch: Option<u64>,
        /// Epoch the loser tried to write.
        attempted_epoch: u64,
    },

    /// The writer no longer owns the shard or its epoch moved.
    #[error(transparent)]
    Fenced(#[from] Fenced),

    /// The manifest epoch cannot be raised without overflowing `u64`.
    #[error("manifest epoch for shard {shard} overflowed at {epoch}")]
    EpochOverflow {
        /// Shard whose epoch overflowed.
        shard: ShardId,
        /// Current epoch.
        epoch: u64,
    },
}

/// Read, claim, release, seal and fence shards over an object store.
#[derive(Clone, Debug)]
pub struct ManifestStore<S> {
    store: S,
}

impl<S> ManifestStore<S> {
    /// Create a manifest store over `store`.
    pub const fn new(store: S) -> Self {
        Self { store }
    }

    /// Borrow the underlying store.
    pub const fn store(&self) -> &S {
        &self.store
    }

    /// Consume this handle and return the store.
    pub fn into_store(self) -> S {
        self.store
    }
}

impl<S: ObjectStore> ManifestStore<S> {
    /// Read the manifest for `shard`, or `Ok(None)` when it does not exist.
    ///
    /// Malformed manifests are typed errors.
    pub async fn read_optional(&self, shard: ShardId) -> Result<Option<Manifest>, ManifestError> {
        self.get_with_etag(shard)
            .await
            .map(|found| found.map(|(manifest, _)| manifest))
    }

    /// Read the manifest for `shard`.
    ///
    /// A missing manifest is [`ManifestError::NotFound`]; malformed manifests
    /// are `BadJson`/`BadSchema`.
    pub async fn read(&self, shard: ShardId) -> Result<Manifest, ManifestError> {
        self.read_optional(shard)
            .await?
            .ok_or(ManifestError::NotFound(shard))
    }

    /// True when `shard` is currently owned by `node`/`incarnation`.
    ///
    /// A missing manifest is `false`. Malformed manifests are typed errors.
    pub async fn is_owner(
        &self,
        shard: ShardId,
        node: &NodeId,
        incarnation: Incarnation,
    ) -> Result<bool, ManifestError> {
        Ok(self
            .read_optional(shard)
            .await?
            .is_some_and(|manifest| manifest.is_owned_by(node, incarnation)))
    }

    /// Verify a writer's [`Fence`] against the current manifest.
    ///
    /// This is the same check as [`Fence::check`], for callers that already
    /// hold a [`ManifestStore`].
    pub async fn check_fence(&self, fence: &Fence) -> Result<(), ManifestError> {
        fence.check(&self.store).await
    }

    /// Claim `shard` for `owner`/`incarnation`.
    ///
    /// The first claim creates a manifest at epoch 1 with `put_if_absent`.
    /// Later claims compare-and-swap the current manifest, set `state = owned`
    /// and raise `epoch` by exactly one. Snapshot pointers survive a claim.
    ///
    /// This is a single attempt. When another writer wins the same race the
    /// result is [`ManifestError::LostRace`]; callers may retry and will then
    /// claim the winning epoch.
    pub async fn claim(
        &self,
        shard: ShardId,
        owner: impl Into<NodeId>,
        incarnation: impl Into<Incarnation>,
    ) -> Result<Manifest, ManifestError> {
        let owner = owner.into();
        let incarnation = incarnation.into();
        let key = manifest_key(shard);

        let Some(object) = self.store.get(&key).await? else {
            let manifest = Manifest {
                shard,
                epoch: 1,
                owner,
                incarnation,
                state: ManifestState::Owned,
                snapshot: None,
                released_at_ms: None,
            };
            let body = encode_manifest(&manifest)?;
            return match self.store.put_if_absent(&key, body).await {
                Ok(PutOutcome::Stored(_)) => Ok(manifest),
                Ok(PutOutcome::PreconditionFailed) | Err(StoreError::PreconditionFailed(_)) => {
                    Err(ManifestError::LostRace {
                        shard,
                        expected_epoch: None,
                        attempted_epoch: 1,
                    })
                }
                Err(error) => Err(error.into()),
            };
        };

        let current = decode_manifest(&key, &object.data)?;
        let attempted_epoch = current
            .epoch
            .checked_add(1)
            .ok_or(ManifestError::EpochOverflow {
                shard,
                epoch: current.epoch,
            })?;
        let manifest = Manifest {
            shard,
            epoch: attempted_epoch,
            owner,
            incarnation,
            state: ManifestState::Owned,
            snapshot: current.snapshot,
            released_at_ms: None,
        };
        let body = encode_manifest(&manifest)?;
        match self.store.put_if_match(&key, body, &object.meta.etag).await {
            Ok(PutOutcome::Stored(_)) => Ok(manifest),
            Ok(PutOutcome::PreconditionFailed) | Err(StoreError::PreconditionFailed(_)) => {
                Err(ManifestError::LostRace {
                    shard,
                    expected_epoch: Some(current.epoch),
                    attempted_epoch,
                })
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Release `shard` from `owner`/`incarnation`.
    ///
    /// Only the current owner may release an `owned` manifest. The manifest is
    /// compare-and-swapped to `state = released`, the epoch rises by exactly
    /// one, and the snapshot pointer is preserved. The current wall-clock time
    /// is recorded in `released_at_ms`.
    pub async fn release(
        &self,
        shard: ShardId,
        owner: impl Into<NodeId>,
        incarnation: impl Into<Incarnation>,
    ) -> Result<Manifest, ManifestError> {
        self.release_at(shard, owner, incarnation, unix_millis())
            .await
    }

    /// Like [`ManifestStore::release`], but with an explicit release timestamp.
    pub async fn release_at(
        &self,
        shard: ShardId,
        owner: impl Into<NodeId>,
        incarnation: impl Into<Incarnation>,
        released_at_ms: u64,
    ) -> Result<Manifest, ManifestError> {
        let owner = owner.into();
        let incarnation = incarnation.into();
        let key = manifest_key(shard);
        let (current, etag) = self
            .get_with_etag(shard)
            .await?
            .ok_or(ManifestError::NotFound(shard))?;

        let expected = Fence::new(shard, owner, incarnation, current.epoch);
        if !expected.matches(&current) {
            return Err(expected.fenced(Some(current)).into());
        }

        let next_epoch = current
            .epoch
            .checked_add(1)
            .ok_or(ManifestError::EpochOverflow {
                shard,
                epoch: current.epoch,
            })?;
        let next = Manifest {
            shard,
            epoch: next_epoch,
            owner: current.owner,
            incarnation: current.incarnation,
            state: ManifestState::Released,
            snapshot: current.snapshot,
            released_at_ms: Some(released_at_ms),
        };
        let body = encode_manifest(&next)?;
        match self.store.put_if_match(&key, body, &etag).await {
            Ok(PutOutcome::Stored(_)) => Ok(next),
            Ok(PutOutcome::PreconditionFailed) | Err(StoreError::PreconditionFailed(_)) => {
                Err(ManifestError::LostRace {
                    shard,
                    expected_epoch: Some(current.epoch),
                    attempted_epoch: next_epoch,
                })
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Commit a snapshot pointer as the current owner.
    ///
    /// This is the compare-and-swap snapshot commit described in section 7:
    /// the caller must still own the shard at `expected_epoch`, and the commit
    /// raises the epoch by exactly one. Slower writers get
    /// [`ManifestError::Fenced`]; concurrent commits get
    /// [`ManifestError::LostRace`].
    pub async fn commit_snapshot(
        &self,
        shard: ShardId,
        owner: impl Into<NodeId>,
        incarnation: impl Into<Incarnation>,
        expected_epoch: u64,
        snapshot: SnapshotPointer,
    ) -> Result<Manifest, ManifestError> {
        let owner = owner.into();
        let incarnation = incarnation.into();
        let key = manifest_key(shard);
        let (current, etag) = self
            .get_with_etag(shard)
            .await?
            .ok_or(ManifestError::NotFound(shard))?;

        let expected = Fence::new(shard, owner, incarnation, expected_epoch);
        if !expected.matches(&current) {
            return Err(expected.fenced(Some(current)).into());
        }

        let next_epoch = current
            .epoch
            .checked_add(1)
            .ok_or(ManifestError::EpochOverflow {
                shard,
                epoch: current.epoch,
            })?;
        let next = Manifest {
            shard,
            epoch: next_epoch,
            owner: current.owner,
            incarnation: current.incarnation,
            state: ManifestState::Owned,
            snapshot: Some(snapshot),
            released_at_ms: None,
        };
        let body = encode_manifest(&next)?;
        match self.store.put_if_match(&key, body, &etag).await {
            Ok(PutOutcome::Stored(_)) => Ok(next),
            Ok(PutOutcome::PreconditionFailed) | Err(StoreError::PreconditionFailed(_)) => {
                Err(ManifestError::LostRace {
                    shard,
                    expected_epoch: Some(current.epoch),
                    attempted_epoch: next_epoch,
                })
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Write a seal for `node`/`incarnation` at `next_seq`.
    ///
    /// The documented marker is the zero-byte
    /// `wal/<node>/<incarnation>/<next_seq:020>.seal`. Because the suffix means
    /// that key does not collide with the uploader's
    /// `wal/<node>/<incarnation>/<next_seq:020>` key, the seal also places a
    /// valid empty WAL object at the exact upload key. A live writer that
    /// uploads at the same sequence therefore gets a real `put_if_absent`
    /// collision and [`crate::manifest::Fence::upload_collision`] maps it to
    /// [`ManifestError::Fenced`]. The empty WAL object opens cleanly with the
    /// WAL `WalObjectReader` and contains no records.
    ///
    /// Both writes are `put_if_absent`, so sealing is idempotent: when both
    /// objects already exist the result is [`SealOutcome::AlreadySealed`].
    pub async fn seal(
        &self,
        node: &NodeId,
        incarnation: Incarnation,
        next_seq: u64,
    ) -> Result<SealOutcome, ManifestError> {
        let marker = seal_key(node, incarnation, next_seq);
        let sequence = wal_sequence_key(node, incarnation, next_seq);

        let marker_written = match self.store.put_if_absent(&marker, Vec::new()).await {
            Ok(PutOutcome::Stored(_)) => true,
            Ok(PutOutcome::PreconditionFailed) | Err(StoreError::PreconditionFailed(_)) => false,
            Err(error) => return Err(error.into()),
        };
        // Always ensure the sequence barrier exists, even when an older or
        // partial seal already left the marker behind.
        match self
            .store
            .put_if_absent(&sequence, empty_wal_object())
            .await
        {
            Ok(PutOutcome::Stored(_))
            | Ok(PutOutcome::PreconditionFailed)
            | Err(StoreError::PreconditionFailed(_)) => {}
            Err(error) => return Err(error.into()),
        }

        if marker_written {
            Ok(SealOutcome::Sealed)
        } else {
            Ok(SealOutcome::AlreadySealed)
        }
    }

    /// Seal the WAL of a shard's previous owner.
    ///
    /// This is a convenience alias for [`ManifestStore::seal`]; the shard is
    /// only used for call-site context because one object holds every shard of
    /// a node incarnation.
    pub async fn seal_owner_wal(
        &self,
        _shard: ShardId,
        owner: &NodeId,
        incarnation: Incarnation,
        next_seq: u64,
    ) -> Result<SealOutcome, ManifestError> {
        self.seal(owner, incarnation, next_seq).await
    }

    /// Take over `shard` for a new owner.
    ///
    /// The documented order is: read the previous manifest, seal the previous
    /// owner's WAL at `next_wal_seq`, then claim the shard. The previous
    /// manifest is returned for snapshot loading and replay. An absent
    /// manifest needs no seal; a later lost claim race is
    /// [`ManifestError::LostRace`] and the caller may retry.
    pub async fn takeover(
        &self,
        shard: ShardId,
        new_owner: impl Into<NodeId>,
        incarnation: impl Into<Incarnation>,
        next_wal_seq: u64,
    ) -> Result<Takeover, ManifestError> {
        let previous = self.read_optional(shard).await?;
        let seal = match &previous {
            Some(previous) => Some(
                self.seal(&previous.owner, previous.incarnation, next_wal_seq)
                    .await?,
            ),
            None => None,
        };
        let manifest = self.claim(shard, new_owner, incarnation).await?;
        Ok(Takeover {
            previous,
            seal,
            manifest,
        })
    }

    async fn get_with_etag(
        &self,
        shard: ShardId,
    ) -> Result<Option<(Manifest, String)>, ManifestError> {
        let key = manifest_key(shard);
        match self.store.get(&key).await? {
            Some(object) => {
                let manifest = decode_manifest(&key, &object.data)?;
                Ok(Some((manifest, object.meta.etag)))
            }
            None => Ok(None),
        }
    }
}

fn unix_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis().min(u128::from(u64::MAX)) as u64)
        .unwrap_or(0)
}
