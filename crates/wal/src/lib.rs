//! Write-ahead log for aggbalancer (issues #7 and #8).
//!
//! The crate has three layers, all following `docs/formats/wal.md`:
//!
//! * [`LocalWal`] — the append-only local file. See its documentation for
//!   sequence allocation, group commit and torn-tail rules, and [`WalConfig`]
//!   for size limits.
//! * [`Uploader`] — buffers records and uploads immutable objects keyed by
//!   `wal/<node>/<incarnation>/<seq:020>`. See [`UploaderConfig`] and
//!   [`AckMode`] for flushing, acknowledgement and backpressure.
//! * [`WalObjectReader`] — reads the trailer and footer of an uploaded object,
//!   then range-reads only the blocks for a requested shard.
//!
//! ```no_run
//! use aggbalancer_core::AckMode;
//! use aggbalancer_wal::{LocalWal, Record, WalConfig};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let mut wal = LocalWal::open("/var/lib/aggbalancer", 7u64, WalConfig::default())?;
//! let batch = vec![Record {
//!     shard: 42,
//!     seq: 0, // ignored; LocalWal assigns the real sequence
//!     event_time_ms: 1_700_000_000_000,
//!     event_id: Some(b"event-1".to_vec()),
//!     payload: b"payload".to_vec(),
//! }];
//! let outcome = wal.append(&batch, AckMode::Fsync)?;
//! assert!(outcome.fsynced);
//! # Ok(())
//! # }
//! ```
//!
//! # Format note
//!
//! `docs/formats/wal.md` calls footer entries "32 bytes" but lists fields that
//! occupy 36. This implementation follows the field list; see
//! [`FOOTER_ENTRY_LEN`].

#![forbid(unsafe_code)]

pub mod codec;
mod error;
mod local;
pub mod object;
mod reader;
mod store;
mod upload;

pub use codec::{
    FIXED_BODY_LEN, FLAG_EVENT_ID, MAX_EVENT_ID_LEN, MAX_PAYLOAD_LEN, decode_record, encode_record,
    encoded_len,
};
pub use error::WalError;
pub use local::{
    AppendOutcome, FRAME_PREFIX_LEN, HEADER_FLAGS, HEADER_LEN, HEADER_MAGIC, HEADER_RESERVED,
    HEADER_VERSION, LocalWal, RecordIter, SeqRange, WalConfig,
};
pub use object::{
    BLOCK_PREFIX_LEN, COMPRESSION_LEVEL, DEFAULT_FLUSH_INTERVAL_MS, DEFAULT_MAX_BUFFERED_BYTES,
    DEFAULT_MAX_OBJECT_BYTES, DEFAULT_TARGET_BLOCK_BYTES, FOOTER_ENTRY_LEN, FOOTER_SUFFIX_LEN,
    FooterEntry, OBJECT_FLAGS, OBJECT_HEADER_LEN, OBJECT_MAGIC, OBJECT_TRAILER_LEN, OBJECT_VERSION,
    encode_object, first_seq, object_key,
};
pub use reader::WalObjectReader;
pub use store::ObjectStoreSource;
pub use upload::{
    FlushOutcome, SubmitOutcome, UploadedObject, Uploader, UploaderConfig, WalUploader,
    WalUploaderConfig,
};

/// One event record stored in the WAL.
///
/// `seq` is the per-incarnation sequence number. Records passed to
/// [`LocalWal::append`] may leave it at any value: the WAL ignores it and
/// assigns the real sequence before writing. Records returned by
/// [`LocalWal::read_from`] or [`LocalWal::read_all`] carry the assigned value.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Record {
    /// Shard this event belongs to.
    pub shard: u32,
    /// Per-incarnation sequence number.
    pub seq: u64,
    /// Event time in milliseconds since the Unix epoch.
    pub event_time_ms: i64,
    /// Optional event id. `Some(Vec::new())` is distinct from `None` and is
    /// preserved by the encoding.
    pub event_id: Option<Vec<u8>>,
    /// Opaque event payload.
    pub payload: Vec<u8>,
}

impl Record {
    /// Creates a record without an event id. `seq` is left at zero; the local
    /// WAL assigns it on append.
    pub fn new(shard: u32, event_time_ms: i64, payload: impl AsRef<[u8]>) -> Self {
        Self {
            shard,
            seq: 0,
            event_time_ms,
            event_id: None,
            payload: payload.as_ref().to_vec(),
        }
    }

    /// Sets the event id.
    pub fn with_event_id(mut self, event_id: impl AsRef<[u8]>) -> Self {
        self.event_id = Some(event_id.as_ref().to_vec());
        self
    }

    /// Sets the sequence number. Mostly useful in tests and when reconstructing
    /// expected records; [`LocalWal::append`] overrides it.
    pub fn with_seq(mut self, seq: u64) -> Self {
        self.seq = seq;
        self
    }
}

/// A batch is simply a sequence of records.
pub type Batch = Vec<Record>;
