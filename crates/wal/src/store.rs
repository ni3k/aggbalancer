//! Small adapter for accepting object stores in public constructors.
//!
//! Most callers have an `Arc<MemoryStore>`, `Arc<LocalStore>` or
//! `Arc<dyn ObjectStore>`. Tests often have a concrete store they borrow. This
//! trait lets [`crate::Uploader`] and [`crate::WalObjectReader`] accept either
//! an `Arc` or a borrow of a cloneable store without exposing separate
//! constructors everywhere.

use std::sync::Arc;

use aggbalancer_core::ObjectStore;

/// A value that can be used as a shared object store.
pub trait ObjectStoreSource {
    /// Returns the shared trait-object handle.
    fn into_object_store(self) -> Arc<dyn ObjectStore>;
}

impl ObjectStoreSource for Arc<dyn ObjectStore> {
    fn into_object_store(self) -> Arc<dyn ObjectStore> {
        self
    }
}

impl<S: ObjectStore + 'static> ObjectStoreSource for Arc<S> {
    fn into_object_store(self) -> Arc<dyn ObjectStore> {
        self
    }
}

impl<S: ObjectStore + Clone + 'static> ObjectStoreSource for &S {
    fn into_object_store(self) -> Arc<dyn ObjectStore> {
        Arc::new(self.clone())
    }
}
