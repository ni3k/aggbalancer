//! A cloneable, type-erased object-store handle.
//!
//! [`aggbalancer_shard::ShardManager`] is generic over a concrete store, but the
//! daemon can be configured with either [`MemoryStore`] or [`LocalStore`] at
//! runtime. This newtype lets one concrete `ShardManager<SharedStore>` type be
//! used for both, without a generic router in the binary.

use std::sync::Arc;

use aggbalancer_core::object_store::StoreResult;
use aggbalancer_core::{Object, ObjectMeta, ObjectStore, PutOutcome};
use async_trait::async_trait;

/// A cheap-to-clone `Arc<dyn ObjectStore>` wrapper.
#[derive(Clone)]
pub struct SharedStore(Arc<dyn ObjectStore>);

impl SharedStore {
    /// Wrap any object store.
    pub fn new<S>(store: S) -> Self
    where
        S: ObjectStore + 'static,
    {
        Self(Arc::new(store))
    }

    /// Wrap an already type-erased store.
    pub fn from_arc(store: Arc<dyn ObjectStore>) -> Self {
        Self(store)
    }

    /// Borrow the underlying `Arc`.
    pub fn arc(&self) -> Arc<dyn ObjectStore> {
        Arc::clone(&self.0)
    }
}

impl std::fmt::Debug for SharedStore {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SharedStore")
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl ObjectStore for SharedStore {
    async fn get(&self, key: &str) -> StoreResult<Option<Object>> {
        self.0.get(key).await
    }

    async fn get_range(&self, key: &str, start: u64, end: u64) -> StoreResult<Option<Vec<u8>>> {
        self.0.get_range(key, start, end).await
    }

    async fn put_if_absent(&self, key: &str, data: Vec<u8>) -> StoreResult<PutOutcome> {
        self.0.put_if_absent(key, data).await
    }

    async fn put_if_match(&self, key: &str, data: Vec<u8>, etag: &str) -> StoreResult<PutOutcome> {
        self.0.put_if_match(key, data, etag).await
    }

    async fn put(&self, key: &str, data: Vec<u8>) -> StoreResult<ObjectMeta> {
        self.0.put(key, data).await
    }

    async fn list(&self, prefix: &str) -> StoreResult<Vec<ObjectMeta>> {
        self.0.list(prefix).await
    }

    async fn delete(&self, key: &str) -> StoreResult<()> {
        self.0.delete(key).await
    }
}
