//! Blob storage for snapshots.

use aggbalancer_core::{ObjectStore, PutOutcome, ShardId};
use aggbalancer_manifest::SnapshotPointer;

use crate::container::{Snapshot, blob_key, parse_blob_key};
use crate::error::SnapshotError;

/// Read and write snapshot blobs over an object store.
#[derive(Clone, Debug)]
pub struct SnapshotStore<S> {
    store: S,
}

impl<S> SnapshotStore<S> {
    /// Create a snapshot store over `store`.
    pub const fn new(store: S) -> Self {
        Self { store }
    }

    /// Borrow the underlying object store.
    pub const fn store(&self) -> &S {
        &self.store
    }

    /// Consume this handle and return the store.
    pub fn into_store(self) -> S {
        self.store
    }
}

impl<S: ObjectStore> SnapshotStore<S> {
    /// Write `snapshot` at `shards/<shard>/snap/<epoch>-<n>`.
    ///
    /// The write is `put_if_absent`. Re-writing byte-identical content is
    /// idempotent and succeeds; a different object already at the key is
    /// [`SnapshotError::BlobExists`].
    pub async fn write_blob(&self, snapshot: &Snapshot, n: u64) -> Result<String, SnapshotError> {
        let key = blob_key(snapshot.shard(), snapshot.epoch(), n);
        let bytes = snapshot.encode()?;
        match self.store.put_if_absent(&key, bytes.clone()).await? {
            PutOutcome::Stored(_) => Ok(key),
            PutOutcome::PreconditionFailed => {
                let existing = self
                    .store
                    .get(&key)
                    .await?
                    .ok_or_else(|| SnapshotError::NotFound(key.clone()))?;
                if existing.data == bytes {
                    Ok(key)
                } else {
                    Err(SnapshotError::BlobExists(key))
                }
            }
        }
    }

    /// Read and decode one blob by full key.
    pub async fn read_blob(&self, key: &str) -> Result<Snapshot, SnapshotError> {
        let object = self
            .store
            .get(key)
            .await?
            .ok_or_else(|| SnapshotError::NotFound(key.to_owned()))?;
        Snapshot::decode(&object.data)
    }

    /// Write a blob and build the manifest pointer for it.
    pub async fn publish(
        &self,
        snapshot: &Snapshot,
        n: u64,
        covered_offset: u64,
    ) -> Result<SnapshotPointer, SnapshotError> {
        let key = self.write_blob(snapshot, n).await?;
        Ok(SnapshotPointer {
            key,
            covered_seq: snapshot.covered_seq(),
            covered_offset,
        })
    }

    /// Read the blob named by a manifest pointer and validate it against
    /// `shard` and the pointer itself.
    ///
    /// The snapshot's `epoch` is the owner epoch at capture time. Committing a
    /// snapshot raises the manifest epoch, so the manifest epoch is expected to
    /// be one greater and is deliberately not compared. The blob key embeds the
    /// capture epoch and must agree with the blob.
    pub async fn read_pointer(
        &self,
        shard: ShardId,
        pointer: &SnapshotPointer,
    ) -> Result<Snapshot, SnapshotError> {
        let parsed = parse_blob_key(&pointer.key)
            .ok_or_else(|| SnapshotError::InvalidKey(pointer.key.clone()))?;
        if parsed.shard != shard {
            return Err(SnapshotError::ShardMismatch {
                expected: shard,
                actual: parsed.shard,
            });
        }

        let snapshot = self.read_blob(&pointer.key).await?;
        if snapshot.shard() != shard {
            return Err(SnapshotError::ShardMismatch {
                expected: shard,
                actual: snapshot.shard(),
            });
        }
        if snapshot.epoch() != parsed.epoch {
            return Err(SnapshotError::EpochMismatch {
                expected: parsed.epoch,
                actual: snapshot.epoch(),
            });
        }
        if pointer.covered_seq != snapshot.covered_seq() {
            return Err(SnapshotError::PointerMismatch {
                field: "covered_seq",
            });
        }
        Ok(snapshot)
    }
}
