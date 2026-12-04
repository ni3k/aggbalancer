//! In-memory object store.
//!
//! The whole map is protected by one [`std::sync::Mutex`], so conditional
//! writes are atomic with respect to every other operation. The mutex is never
//! held across an `await`, which keeps the implementation free of async lock
//! ordering hazards.
//!
//! Every successful write allocates a new version, so an etag changes even when
//! the bytes are identical. Reads never mutate the version, so an etag is
//! stable while an object is unchanged.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

use aggbalancer_core::object_store::StoreResult;
use aggbalancer_core::{Object, ObjectMeta, ObjectStore, PutOutcome, StoreError};
use async_trait::async_trait;

use crate::util::{content_hash, etag_for};

#[derive(Default)]
struct State {
    objects: BTreeMap<String, Entry>,
    next_version: u64,
}

#[derive(Clone)]
struct Entry {
    data: Vec<u8>,
    meta: ObjectMeta,
}

/// A deterministic, thread-safe in-memory store.
#[derive(Clone, Default)]
pub struct MemoryStore {
    state: Arc<Mutex<State>>,
}

impl MemoryStore {
    /// Creates an empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> StoreResult<MutexGuard<'_, State>> {
        self.state
            .lock()
            .map_err(|_| StoreError::Other("memory store mutex poisoned".to_owned()))
    }

    fn store_locked(state: &mut State, key: &str, data: Vec<u8>) -> ObjectMeta {
        state.next_version = state.next_version.saturating_add(1);
        let meta = ObjectMeta {
            key: key.to_owned(),
            size: u64::try_from(data.len()).unwrap_or(u64::MAX),
            etag: etag_for(state.next_version, content_hash(&data)),
        };
        state.objects.insert(
            key.to_owned(),
            Entry {
                data,
                meta: meta.clone(),
            },
        );
        meta
    }
}

#[async_trait]
impl ObjectStore for MemoryStore {
    async fn get(&self, key: &str) -> StoreResult<Option<Object>> {
        let state = self.lock()?;
        Ok(state.objects.get(key).map(|entry| Object {
            meta: entry.meta.clone(),
            data: entry.data.clone(),
        }))
    }

    async fn get_range(&self, key: &str, start: u64, end: u64) -> StoreResult<Option<Vec<u8>>> {
        if start > end {
            return Err(StoreError::Other(format!(
                "invalid range for {key}: start {start} > end {end}"
            )));
        }
        let state = self.lock()?;
        let Some(entry) = state.objects.get(key) else {
            return Ok(None);
        };
        let len = u64::try_from(entry.data.len()).unwrap_or(u64::MAX);
        if start >= len {
            return Ok(Some(Vec::new()));
        }
        let end = end.min(len);
        let start_idx = usize::try_from(start).unwrap_or(usize::MAX);
        let end_idx = usize::try_from(end).unwrap_or(usize::MAX);
        Ok(Some(entry.data[start_idx..end_idx].to_vec()))
    }

    async fn put_if_absent(&self, key: &str, data: Vec<u8>) -> StoreResult<PutOutcome> {
        let mut state = self.lock()?;
        if state.objects.contains_key(key) {
            return Ok(PutOutcome::PreconditionFailed);
        }
        let meta = Self::store_locked(&mut state, key, data);
        Ok(PutOutcome::Stored(meta))
    }

    async fn put_if_match(&self, key: &str, data: Vec<u8>, etag: &str) -> StoreResult<PutOutcome> {
        let mut state = self.lock()?;
        let Some(current) = state.objects.get(key) else {
            return Ok(PutOutcome::PreconditionFailed);
        };
        if current.meta.etag != etag {
            return Ok(PutOutcome::PreconditionFailed);
        }
        let meta = Self::store_locked(&mut state, key, data);
        Ok(PutOutcome::Stored(meta))
    }

    async fn put(&self, key: &str, data: Vec<u8>) -> StoreResult<ObjectMeta> {
        let mut state = self.lock()?;
        Ok(Self::store_locked(&mut state, key, data))
    }

    async fn list(&self, prefix: &str) -> StoreResult<Vec<ObjectMeta>> {
        let state = self.lock()?;
        Ok(state
            .objects
            .range(prefix.to_owned()..)
            .take_while(|(key, _)| key.starts_with(prefix))
            .map(|(_, entry)| entry.meta.clone())
            .collect())
    }

    async fn delete(&self, key: &str) -> StoreResult<()> {
        let mut state = self.lock()?;
        state.objects.remove(key);
        Ok(())
    }
}
