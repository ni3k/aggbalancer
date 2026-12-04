//! A small read-view seam over the ring document.
//!
//! Every ingest request recomputes placement from the current ring document,
//! exactly as `docs/architecture.md` §4 requires. [`StaticRing`] is handy for
//! tests and single-shot use; [`SharedRing`] can be updated by the control
//! plane while ingest keeps running.

use std::sync::{Arc, RwLock};

use aggbalancer_core::RingDocument;

/// Supplies the current ring document.
pub trait RingProvider: Send + Sync {
    /// Return a snapshot of the ring document.
    fn ring(&self) -> Arc<RingDocument>;
}

impl RingProvider for Arc<RingDocument> {
    fn ring(&self) -> Arc<RingDocument> {
        Arc::clone(self)
    }
}

impl RingProvider for RingDocument {
    fn ring(&self) -> Arc<RingDocument> {
        Arc::new(self.clone())
    }
}

/// An immutable ring document.
#[derive(Clone, Debug)]
pub struct StaticRing {
    ring: Arc<RingDocument>,
}

impl StaticRing {
    /// Create a static ring from an owned document or an `Arc` of one.
    pub fn new(ring: impl Into<Arc<RingDocument>>) -> Self {
        Self { ring: ring.into() }
    }

    /// Borrow the document.
    pub fn get(&self) -> &RingDocument {
        &self.ring
    }
}

impl RingProvider for StaticRing {
    fn ring(&self) -> Arc<RingDocument> {
        Arc::clone(&self.ring)
    }
}

/// A ring document that can be replaced while requests are in flight.
#[derive(Clone, Debug, Default)]
pub struct SharedRing {
    ring: Arc<RwLock<RingDocument>>,
}

impl SharedRing {
    /// Create a shared ring from an owned document.
    pub fn new(ring: RingDocument) -> Self {
        Self {
            ring: Arc::new(RwLock::new(ring)),
        }
    }

    /// Replace the ring document.
    ///
    /// A previous writer panic does not disable ingest: the poisoned lock is
    /// recovered instead of propagated.
    pub fn update(&self, ring: RingDocument) {
        let mut guard = self
            .ring
            .write()
            .unwrap_or_else(|poison| poison.into_inner());
        *guard = ring;
    }

    /// Clone the current document.
    pub fn get(&self) -> RingDocument {
        self.ring
            .read()
            .unwrap_or_else(|poison| poison.into_inner())
            .clone()
    }
}

impl RingProvider for SharedRing {
    fn ring(&self) -> Arc<RingDocument> {
        Arc::new(self.get())
    }
}
