//! Compare-and-swap storage for the ring document at `cluster/ring`.
//!
//! The update protocol is:
//!
//! 1. full GET of `cluster/ring`, keeping the etag and the exact old bytes;
//! 2. apply the caller's transformation and require `version == old + 1`;
//! 3. write `cluster/ring-history/<old-version>` with `put_if_absent` (an
//!    already-present history object is ignored), preserving the old body
//!    verbatim;
//! 4. `put_if_match` the new ring with the etag from step 1;
//! 5. on a precondition failure, re-read and retry, bounded by
//!    [`MAX_RING_CAS_ATTEMPTS`].
//!
//! Writing history before the ring CAS is deliberate: a losing writer may store
//! a copy of the old body early, but `put_if_absent` means every old version is
//! recorded exactly once and the winner never loses an audit record. A failed
//! transformation or a version skip is rejected before either write.

use std::sync::Arc;

use aggbalancer_core::{Epoch, ObjectStore, PutOutcome, RingDocument};

use crate::error::{CoordError, Result};

/// Key of the current ring document.
pub const RING_KEY: &str = "cluster/ring";

/// Prefix of historical ring documents.
pub const RING_HISTORY_PREFIX: &str = "cluster/ring-history/";

/// Maximum read-transform-CAS attempts before reporting contention.
pub const MAX_RING_CAS_ATTEMPTS: u32 = 8;

/// Key of the historical body for `version`.
#[must_use]
pub fn history_key(version: Epoch) -> String {
    format!("{RING_HISTORY_PREFIX}{}", version.0)
}

/// The current ring and the validators needed to update it.
#[derive(Clone, Debug)]
pub struct LoadedRing {
    pub document: RingDocument,
    pub etag: String,
    /// Exact object bytes. Retained so history preserves the prior body verbatim
    /// instead of a re-serialization.
    pub raw: Vec<u8>,
}

/// Reads and compare-and-swap updates the ring document.
#[derive(Clone)]
pub struct RingStore {
    store: Arc<dyn ObjectStore>,
}

impl RingStore {
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self { store }
    }

    /// Reads `cluster/ring`.
    ///
    /// Returns `Ok(None)` when the ring does not exist. Malformed JSON is
    /// reported as [`CoordError::Malformed`].
    pub async fn load(&self) -> Result<Option<LoadedRing>> {
        let Some(object) = self.store.get(RING_KEY).await? else {
            return Ok(None);
        };
        let document = decode_ring(RING_KEY, &object.data)?;
        Ok(Some(LoadedRing {
            document,
            etag: object.meta.etag,
            raw: object.data,
        }))
    }

    /// Creates the first ring document with `put_if_absent`.
    ///
    /// Bootstrap code uses this; normal changes go through [`update`](Self::update).
    pub async fn create(&self, document: RingDocument) -> Result<LoadedRing> {
        let body = serde_json::to_vec(&document)?;
        match self.store.put_if_absent(RING_KEY, body.clone()).await? {
            PutOutcome::Stored(meta) => Ok(LoadedRing {
                document,
                etag: meta.etag,
                raw: body,
            }),
            PutOutcome::PreconditionFailed => Err(CoordError::RingExists),
        }
    }

    /// Applies `transform` with a compare-and-swap retry loop.
    ///
    /// `transform` may run more than once, so it must be deterministic and must
    /// not have side effects. It must set the new version to exactly the old
    /// version plus one; any other version, or an error returned by the
    /// transformation, aborts the update without writing history or the ring.
    pub async fn update<F>(&self, mut transform: F) -> Result<RingDocument>
    where
        F: FnMut(&RingDocument) -> Result<RingDocument> + Send,
    {
        for _ in 0..MAX_RING_CAS_ATTEMPTS {
            let Some(current) = self.load().await? else {
                return Err(CoordError::RingNotFound);
            };
            let next = transform(&current.document)?;
            let expected = current
                .document
                .version
                .0
                .checked_add(1)
                .ok_or(CoordError::RingVersionOverflow)?;
            if next.version.0 != expected {
                return Err(CoordError::RingVersionMismatch {
                    expected,
                    got: next.version.0,
                });
            }

            // Serialize before writing anything so an unencodable transformation
            // cannot leave a history object behind.
            let body = serde_json::to_vec(&next)?;

            // History first. An already-present key means someone else already
            // recorded this old version; ignore it.
            match self
                .store
                .put_if_absent(&history_key(current.document.version), current.raw)
                .await?
            {
                PutOutcome::Stored(_) | PutOutcome::PreconditionFailed => {}
            }

            match self
                .store
                .put_if_match(RING_KEY, body, &current.etag)
                .await?
            {
                PutOutcome::Stored(_) => return Ok(next),
                PutOutcome::PreconditionFailed => continue,
            }
        }
        Err(CoordError::RingContention {
            attempts: MAX_RING_CAS_ATTEMPTS,
        })
    }

    /// Reads a historical body, or `Ok(None)` if that version was never stored.
    pub async fn history(&self, version: Epoch) -> Result<Option<RingDocument>> {
        let key = history_key(version);
        let Some(object) = self.store.get(&key).await? else {
            return Ok(None);
        };
        decode_ring(&key, &object.data).map(Some)
    }

    /// Publishes `body` as the next ring version.
    ///
    /// Only the body's content is used; its `version` field is replaced with the
    /// current version plus one, because versions are never reused.
    pub async fn publish(&self, body: RingDocument) -> Result<RingDocument> {
        self.update(move |current| {
            let expected = current
                .version
                .0
                .checked_add(1)
                .ok_or(CoordError::RingVersionOverflow)?;
            let mut next = body.clone();
            next.version = Epoch(expected);
            Ok(next)
        })
        .await
    }

    /// Rolls the cluster back to the body of `historical_version`.
    ///
    /// This is an ordinary compare-and-swap that publishes the historical body
    /// under a fresh version, as required by `docs/formats/ring-document.md`.
    pub async fn rollback(&self, historical_version: Epoch) -> Result<RingDocument> {
        let Some(historical) = self.history(historical_version).await? else {
            return Err(CoordError::HistoryNotFound(historical_version.0));
        };
        self.publish(historical).await
    }
}

fn decode_ring(key: &str, data: &[u8]) -> Result<RingDocument> {
    serde_json::from_slice(data).map_err(|source| CoordError::Malformed {
        key: key.to_owned(),
        source,
    })
}
