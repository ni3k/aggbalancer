//! The object-store seam.
//!
//! All cluster state lives in one bucket; the layout is specified in
//! `docs/bucket-layout.md`. Adapters (in-memory with fault injection, local
//! directory, S3) must pass one shared conformance suite (issue #4).
//!
//! Only three primitives matter for safety:
//!
//! * `put_if_absent` — seals and leases,
//! * `put_if_match` — compare-and-swap on the ring document and manifests,
//! * range reads — replaying only the blocks a shard needs.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};

/// Metadata for one stored object.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectMeta {
    pub key: String,
    pub size: u64,
    /// Opaque validator for `put_if_match`. Adapters may use an ETag, a version
    /// string or a content hash.
    pub etag: String,
}

/// An object and its metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Object {
    pub meta: ObjectMeta,
    pub data: Vec<u8>,
}

/// Result of a conditional write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PutOutcome {
    Stored(ObjectMeta),
    /// The precondition did not hold: the object exists (`put_if_absent`) or its
    /// etag differs (`put_if_match`).
    PreconditionFailed,
}

#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("object not found: {0}")]
    NotFound(String),

    #[error("precondition failed for {0}")]
    PreconditionFailed(String),

    #[error("injected fault: {0}")]
    Injected(String),

    #[error("io: {0}")]
    Io(String),

    #[error("object store: {0}")]
    Other(String),
}

pub type StoreResult<T> = std::result::Result<T, StoreError>;

#[async_trait]
pub trait ObjectStore: Send + Sync {
    /// Reads a whole object, or `Ok(None)` if it does not exist.
    async fn get(&self, key: &str) -> StoreResult<Option<Object>>;

    /// Reads `[start, end)` of an object. `end` beyond the object is clamped.
    async fn get_range(&self, key: &str, start: u64, end: u64) -> StoreResult<Option<Vec<u8>>>;

    /// Writes only if the key does not exist.
    async fn put_if_absent(&self, key: &str, data: Vec<u8>) -> StoreResult<PutOutcome>;

    /// Writes only if the current object's etag equals `etag`.
    async fn put_if_match(&self, key: &str, data: Vec<u8>, etag: &str) -> StoreResult<PutOutcome>;

    /// Unconditional write, used for reports and other replaceable objects.
    async fn put(&self, key: &str, data: Vec<u8>) -> StoreResult<ObjectMeta>;

    /// Lists objects under a prefix. Order is unspecified.
    async fn list(&self, prefix: &str) -> StoreResult<Vec<ObjectMeta>>;

    /// Deletes an object. Deleting a missing key succeeds.
    async fn delete(&self, key: &str) -> StoreResult<()>;
}
