//! Local write-ahead log for aggbalancer (issue #7).
//!
//! This crate implements only the **local** WAL. The uploaded WAL object format
//! and uploader are issue #8 and deliberately live elsewhere.
//!
//! The record encoding and local file layout follow `docs/formats/wal.md`.
//! See [`LocalWal`] for file layout, sequence allocation, group commit and the
//! torn-tail rules, and [`WalConfig`] for size limits.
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

#![forbid(unsafe_code)]

pub mod codec;
mod error;
mod local;

pub use codec::{
    FIXED_BODY_LEN, FLAG_EVENT_ID, MAX_EVENT_ID_LEN, MAX_PAYLOAD_LEN, decode_record, encode_record,
    encoded_len,
};
pub use error::WalError;
pub use local::{
    AppendOutcome, FRAME_PREFIX_LEN, HEADER_FLAGS, HEADER_LEN, HEADER_MAGIC, HEADER_RESERVED,
    HEADER_VERSION, LocalWal, RecordIter, SeqRange, WalConfig,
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
