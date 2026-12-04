//! Buffered uploader for WAL objects.
//!
//! The uploader batches records for all shards owned by one node into objects
//! of the format implemented in [`crate::object`]. It is deliberately driven by
//! the caller: [`Uploader::maybe_flush`] is called with the caller's monotonic
//! clock, so this crate needs no timer or runtime of its own.
//!
//! # Acknowledgement modes
//!
//! * [`AckMode::Upload`] — `submit` buffers the records and waits until a flush
//!   that includes them has succeeded against the object store. A successful
//!   return therefore means the records are in an uploaded object.
//! * [`AckMode::Fsync`] — the caller has already fsynced the local WAL. The
//!   records are queued without contacting the object store; a later
//!   `maybe_flush` or `flush` uploads them. This is the low-latency mode.
//!
//! # Backpressure
//!
//! `submit` never drops records. If accepting a batch would push the encoded
//! buffer above [`UploaderConfig::max_buffered_bytes`], it returns
//! [`WalError::Backpressure`] and leaves both the buffer and the batch
//! untouched. The HTTP layer maps that error to 503.
//!
//! # Fencing
//!
//! Every object is written with `put_if_absent`. A `PreconditionFailed`
//! outcome becomes [`WalError::Fenced`]; the records for that object stay in
//! the buffer so the caller can decide what to do, but the uploader does not
//! retry the colliding write by itself.

use std::sync::Arc;

use aggbalancer_core::{AckMode, Incarnation, NodeId, ObjectStore, PutOutcome, StoreError};

use crate::Record;
use crate::codec::encoded_len;
use crate::error::WalError;
use crate::object::{
    DEFAULT_FLUSH_INTERVAL_MS, DEFAULT_MAX_BUFFERED_BYTES, DEFAULT_MAX_OBJECT_BYTES,
    DEFAULT_TARGET_BLOCK_BYTES, encode_object, first_seq, object_key,
};
use crate::store::ObjectStoreSource;

/// Configuration for an [`Uploader`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploaderConfig {
    /// Target uncompressed size of one block. Larger records get their own
    /// block rather than being split.
    pub target_block_bytes: usize,

    /// Maximum uncompressed bytes placed in one object. If a flush has more
    /// data, it writes several objects. A single record larger than this limit
    /// is still written (alone) rather than dropped.
    pub max_object_bytes: usize,

    /// Time-based flush interval, in milliseconds of the caller's monotonic
    /// clock.
    pub flush_interval_ms: u64,

    /// Maximum encoded bytes `submit` may hold before returning backpressure.
    pub max_buffered_bytes: usize,
}

impl Default for UploaderConfig {
    fn default() -> Self {
        Self {
            target_block_bytes: DEFAULT_TARGET_BLOCK_BYTES,
            max_object_bytes: DEFAULT_MAX_OBJECT_BYTES,
            flush_interval_ms: DEFAULT_FLUSH_INTERVAL_MS,
            max_buffered_bytes: DEFAULT_MAX_BUFFERED_BYTES,
        }
    }
}

impl UploaderConfig {
    /// Returns the default configuration.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the target uncompressed block size.
    pub fn with_target_block_bytes(mut self, target_block_bytes: usize) -> Self {
        self.target_block_bytes = target_block_bytes;
        self
    }

    /// Sets the maximum uncompressed bytes per object.
    pub fn with_max_object_bytes(mut self, max_object_bytes: usize) -> Self {
        self.max_object_bytes = max_object_bytes;
        self
    }

    /// Sets the flush interval in milliseconds.
    pub fn with_flush_interval_ms(mut self, flush_interval_ms: u64) -> Self {
        self.flush_interval_ms = flush_interval_ms;
        self
    }

    /// Sets the maximum number of buffered encoded bytes.
    pub fn with_max_buffered_bytes(mut self, max_buffered_bytes: usize) -> Self {
        self.max_buffered_bytes = max_buffered_bytes;
        self
    }
}

/// Alias matching the crate's `Wal*` naming convention.
pub type WalUploaderConfig = UploaderConfig;

/// Metadata for one object written by a flush.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadedObject {
    /// Object key under `wal/<node>/<incarnation>/<seq:020>`.
    pub key: String,
    /// Smallest sequence in the object.
    pub first_seq: u64,
    /// Largest sequence in the object.
    pub last_seq: u64,
    /// Number of records in the object (across all shards).
    pub record_count: usize,
    /// Encoded object size in bytes.
    pub size: u64,
}

/// Result of [`Uploader::flush`] or [`Uploader::maybe_flush`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FlushOutcome {
    /// Objects written, in ascending first-sequence order.
    pub objects: Vec<UploadedObject>,
    /// Total records uploaded by this flush.
    pub records_uploaded: usize,
}

impl FlushOutcome {
    /// True when the flush had nothing to upload.
    pub fn is_empty(&self) -> bool {
        self.objects.is_empty()
    }
}

/// Result of [`Uploader::submit`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SubmitOutcome {
    /// Records accepted into the buffer by this call.
    pub queued_records: usize,
    /// Objects uploaded before `submit` returned. Non-empty for
    /// [`AckMode::Upload`], empty for [`AckMode::Fsync`] unless an earlier
    /// forced flush also drained this batch.
    pub objects: Vec<UploadedObject>,
}

impl SubmitOutcome {
    /// Number of records uploaded before the call returned.
    pub fn records_uploaded(&self) -> usize {
        self.objects.iter().map(|object| object.record_count).sum()
    }
}

/// Buffers records and uploads them as immutable WAL objects.
///
/// See the module documentation for acknowledgement, backpressure and fencing
/// semantics.
pub struct Uploader {
    store: Arc<dyn ObjectStore>,
    node: NodeId,
    incarnation: Incarnation,
    config: UploaderConfig,
    buffer: Vec<Record>,
    buffered_bytes: usize,
    last_flush_ms: u64,
}

/// Alias matching the crate's `Wal*` naming convention.
pub type WalUploader = Uploader;

impl Uploader {
    /// Creates an uploader for one node incarnation.
    pub fn new(
        store: impl ObjectStoreSource,
        node: impl Into<NodeId>,
        incarnation: impl Into<Incarnation>,
        config: UploaderConfig,
    ) -> Self {
        Self {
            store: store.into_object_store(),
            node: node.into(),
            incarnation: incarnation.into(),
            config,
            buffer: Vec::new(),
            buffered_bytes: 0,
            last_flush_ms: 0,
        }
    }

    /// Creates an uploader from an `Arc<S>` object store.
    pub fn with_arc<S: ObjectStore + 'static>(
        store: Arc<S>,
        node: impl Into<NodeId>,
        incarnation: impl Into<Incarnation>,
        config: UploaderConfig,
    ) -> Self {
        Self::new(store, node, incarnation, config)
    }

    /// Creates an uploader from an owned object store.
    pub fn from_store<S: ObjectStore + 'static>(
        store: S,
        node: impl Into<NodeId>,
        incarnation: impl Into<Incarnation>,
        config: UploaderConfig,
    ) -> Self {
        Self::new(Arc::new(store), node, incarnation, config)
    }

    /// Node identifier used in object keys.
    pub fn node(&self) -> &NodeId {
        &self.node
    }

    /// Incarnation used in object keys.
    pub fn incarnation(&self) -> Incarnation {
        self.incarnation
    }

    /// Active configuration.
    pub fn config(&self) -> &UploaderConfig {
        &self.config
    }

    /// Encoded bytes currently buffered.
    pub fn buffered_bytes(&self) -> usize {
        self.buffered_bytes
    }

    /// Records currently buffered and not yet uploaded.
    pub fn buffered_record_count(&self) -> usize {
        self.buffer.len()
    }

    /// Borrow the currently buffered records.
    pub fn pending_records(&self) -> &[Record] {
        &self.buffer
    }

    /// Buffers `records` and optionally waits for an upload.
    ///
    /// See the module documentation for the exact [`AckMode`] split. The batch
    /// is validated and its encoded size computed before anything is buffered,
    /// so a [`WalError::Backpressure`] or validation error leaves the uploader
    /// unchanged.
    pub async fn submit(
        &mut self,
        records: &[Record],
        ack_mode: AckMode,
    ) -> Result<SubmitOutcome, WalError> {
        if records.is_empty() {
            return Ok(SubmitOutcome::default());
        }

        let mut incoming = 0usize;
        for record in records {
            let len = encoded_len(record)?;
            incoming = incoming.checked_add(len).ok_or(WalError::Backpressure {
                buffered: self.buffered_bytes,
                incoming: usize::MAX,
                max: self.config.max_buffered_bytes,
            })?;
        }

        let total = self
            .buffered_bytes
            .checked_add(incoming)
            .ok_or(WalError::Backpressure {
                buffered: self.buffered_bytes,
                incoming,
                max: self.config.max_buffered_bytes,
            })?;
        if total > self.config.max_buffered_bytes {
            return Err(WalError::Backpressure {
                buffered: self.buffered_bytes,
                incoming,
                max: self.config.max_buffered_bytes,
            });
        }

        self.buffer.extend_from_slice(records);
        self.buffered_bytes = total;

        let outcome = SubmitOutcome {
            queued_records: records.len(),
            objects: Vec::new(),
        };

        match ack_mode {
            AckMode::Fsync => Ok(outcome),
            AckMode::Upload => {
                let flush = self.flush().await?;
                Ok(SubmitOutcome {
                    queued_records: outcome.queued_records,
                    objects: flush.objects,
                })
            }
        }
    }

    /// Flushes when the interval elapsed or the buffer reached the object-size
    /// limit.
    ///
    /// `now_monotonic_ms` is the caller's monotonic clock. An empty buffer is
    /// never uploaded.
    pub async fn maybe_flush(&mut self, now_monotonic_ms: u64) -> Result<FlushOutcome, WalError> {
        if self.buffer.is_empty() {
            return Ok(FlushOutcome::default());
        }

        let size_due = self.buffered_bytes >= self.config.max_object_bytes.max(1);
        let time_due =
            now_monotonic_ms.saturating_sub(self.last_flush_ms) >= self.config.flush_interval_ms;

        if size_due || time_due {
            self.flush_inner(Some(now_monotonic_ms)).await
        } else {
            Ok(FlushOutcome::default())
        }
    }

    /// Forces a flush now, regardless of time or size.
    ///
    /// The caller's clock is not available here, so this does not update the
    /// interval timer; use [`Self::flush_at`] when that matters.
    pub async fn flush(&mut self) -> Result<FlushOutcome, WalError> {
        self.flush_inner(None).await
    }

    /// Forces a flush and marks `now_monotonic_ms` as the last flush time.
    pub async fn flush_at(&mut self, now_monotonic_ms: u64) -> Result<FlushOutcome, WalError> {
        self.flush_inner(Some(now_monotonic_ms)).await
    }

    async fn flush_inner(&mut self, now: Option<u64>) -> Result<FlushOutcome, WalError> {
        if self.buffer.is_empty() {
            return Ok(FlushOutcome::default());
        }

        let mut records = std::mem::take(&mut self.buffer);
        self.buffered_bytes = 0;

        // A single deterministic order across shards makes object boundaries
        // and bytes reproducible for identical input.
        records.sort_by(|left, right| {
            left.seq
                .cmp(&right.seq)
                .then_with(|| left.shard.cmp(&right.shard))
        });

        let chunks = partition(records, self.config.max_object_bytes.max(1))?;
        let mut uploaded = Vec::new();
        let mut records_uploaded = 0usize;

        for (index, chunk) in chunks.iter().enumerate() {
            match self.upload_chunk(chunk).await {
                Ok(object) => {
                    records_uploaded += chunk.len();
                    uploaded.push(object);
                }
                Err(error) => {
                    // Do not lose records. Anything not successfully uploaded
                    // (the failing chunk and every later chunk) goes back into
                    // the buffer.
                    let mut remaining = Vec::new();
                    let mut remaining_bytes = 0usize;
                    for later in &chunks[index..] {
                        for record in later {
                            remaining_bytes =
                                remaining_bytes.saturating_add(encoded_len(record).unwrap_or(0));
                            remaining.push(record.clone());
                        }
                    }
                    self.buffer = remaining;
                    self.buffered_bytes = remaining_bytes;
                    return Err(error);
                }
            }
        }

        debug_assert!(self.buffer.is_empty());
        if let Some(now) = now {
            self.last_flush_ms = now;
        }

        Ok(FlushOutcome {
            objects: uploaded,
            records_uploaded,
        })
    }

    async fn upload_chunk(&self, chunk: &[Record]) -> Result<UploadedObject, WalError> {
        let first = first_seq(chunk)
            .ok_or_else(|| WalError::ObjectEncoding("empty upload chunk".to_owned()))?;
        let last = chunk
            .iter()
            .map(|record| record.seq)
            .max()
            .ok_or_else(|| WalError::ObjectEncoding("empty upload chunk".to_owned()))?;

        let data = encode_object(chunk, self.config.target_block_bytes)?;
        let size = data.len() as u64;
        let key = object_key(&self.node.0, self.incarnation.0, first);

        match self.store.put_if_absent(&key, data).await {
            Ok(PutOutcome::Stored(_)) => Ok(UploadedObject {
                key,
                first_seq: first,
                last_seq: last,
                record_count: chunk.len(),
                size,
            }),
            Ok(PutOutcome::PreconditionFailed) => Err(WalError::Fenced { key }),
            Err(StoreError::PreconditionFailed(_)) => Err(WalError::Fenced { key }),
            Err(error) => Err(WalError::Store(error)),
        }
    }
}

fn partition(records: Vec<Record>, max_object_bytes: usize) -> Result<Vec<Vec<Record>>, WalError> {
    let mut chunks = Vec::new();
    let mut current = Vec::new();
    let mut current_bytes = 0usize;

    for record in records {
        let len = encoded_len(&record)?;
        if !current.is_empty() && current_bytes.saturating_add(len) > max_object_bytes {
            chunks.push(std::mem::take(&mut current));
            current_bytes = 0;
        }
        current_bytes = current_bytes.saturating_add(len);
        current.push(record);
    }
    if !current.is_empty() {
        chunks.push(current);
    }
    Ok(chunks)
}
