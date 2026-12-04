//! Polling watcher for the ring document.
//!
//! Object stores do not push. Nodes poll `cluster/ring`; work is triggered by a
//! change in `version` (or etag), not by the poll itself.
//!
//! **Limitation:** the core [`ObjectStore`] trait has no conditional GET, so each
//! poll performs a normal, full GET and transfers the whole document even when
//! nothing changed. A future store adapter can add conditional GET and let this
//! watcher send `If-None-Match`; until then, callers must budget the request and
//! bandwidth cost. Correctness is unaffected.

use std::sync::Arc;

use aggbalancer_core::{Epoch, ObjectStore, RingDocument};

use crate::error::Result;
use crate::ring_store::RingStore;

#[derive(Clone, Debug)]
struct Seen {
    version: Epoch,
    etag: String,
}

/// Emits a ring document only when the version or etag changed since the last
/// successful poll.
#[derive(Clone)]
pub struct RingWatcher {
    ring: RingStore,
    seen: Option<Seen>,
}

/// Alias matching the shorter "ring watch" wording.
pub type RingWatch = RingWatcher;

impl RingWatcher {
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            ring: RingStore::new(store),
            seen: None,
        }
    }

    /// Polls `cluster/ring`.
    ///
    /// Returns `Some(document)` on the first successful poll and whenever the
    /// version or etag differs from the last successful poll. Repeated unchanged
    /// polls return `None`. If the ring is absent, the last-seen state is
    /// cleared and `None` is returned; a later reappearance is treated as a
    /// change.
    pub async fn poll(&mut self) -> Result<Option<RingDocument>> {
        let Some(loaded) = self.ring.load().await? else {
            self.seen = None;
            return Ok(None);
        };

        let changed = match &self.seen {
            None => true,
            Some(seen) => seen.version != loaded.document.version || seen.etag != loaded.etag,
        };
        self.seen = Some(Seen {
            version: loaded.document.version,
            etag: loaded.etag,
        });

        Ok(if changed { Some(loaded.document) } else { None })
    }

    /// Version observed by the last successful poll, if any.
    #[must_use]
    pub fn last_seen_version(&self) -> Option<Epoch> {
        self.seen.as_ref().map(|seen| seen.version)
    }

    /// Etag observed by the last successful poll, if any.
    #[must_use]
    pub fn last_seen_etag(&self) -> Option<&str> {
        self.seen.as_ref().map(|seen| seen.etag.as_str())
    }
}
