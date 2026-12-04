//! Errors returned by the local WAL.

/// A typed local-WAL failure.
///
/// Validation failures are reported before any bytes are written. I/O failures
/// are wrapped as [`WalError::Io`]; a failure while syncing leaves the records
/// readable but does not advance the durable position.
#[derive(Debug, thiserror::Error)]
pub enum WalError {
    #[error("local WAL I/O: {0}")]
    Io(#[from] std::io::Error),

    #[error("invalid local WAL header: {0}")]
    InvalidHeader(String),

    /// The encoded frame body (`record_len`) is larger than the configured
    /// maximum.
    #[error("frame body is {size} bytes, exceeds the configured maximum of {max}")]
    FrameTooLarge { size: usize, max: usize },

    /// The encoded batch, including the eight-byte frame prefixes, is larger
    /// than the configured maximum.
    #[error("batch is {size} bytes, exceeds the configured maximum of {max}")]
    BatchTooLarge { size: u64, max: usize },

    /// A variable-length record field cannot be represented by the on-disk
    /// width.
    #[error("record field {field} is {size} bytes, exceeds {max}")]
    FieldTooLarge {
        field: &'static str,
        size: usize,
        max: usize,
    },

    /// The bytes do not follow the record encoding in `docs/formats/wal.md`.
    #[error("corrupt WAL record: {0}")]
    CorruptRecord(String),

    /// All `u64` sequence numbers have been consumed for this incarnation.
    #[error("sequence space exhausted for this incarnation")]
    SequenceExhausted,

    /// An earlier I/O failure could not be rolled back. The log refuses further
    /// appends so a caller cannot mistakenly believe a torn write succeeded.
    #[error("local WAL is poisoned: {0}")]
    Poisoned(String),
}
