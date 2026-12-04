//! Typed failures from snapshot encoding, storage, commits and recovery.

use std::fmt;

use aggbalancer_core::{ShardId, StoreError};
use aggbalancer_manifest::ManifestError;
use aggbalancer_plan::PlanError;
use aggbalancer_wal::WalError;
use thiserror::Error;

/// Which recovery budget was exceeded.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BudgetKind {
    /// Maximum number of replayed records.
    Records,
    /// Maximum number of WAL bytes read while replaying.
    Bytes,
}

impl fmt::Display for BudgetKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Records => formatter.write_str("records"),
            Self::Bytes => formatter.write_str("bytes"),
        }
    }
}

/// Every failure produced by this crate.
#[derive(Debug, Error)]
pub enum SnapshotError {
    /// The underlying object store failed.
    #[error("object store: {0}")]
    Store(#[from] StoreError),

    /// Reading a WAL object failed.
    #[error("wal: {0}")]
    Wal(#[from] WalError),

    /// Reading or committing the shard manifest failed.
    #[error("manifest: {0}")]
    Manifest(#[from] ManifestError),

    /// The engine rejected restored state.
    #[error("plan: {0}")]
    Plan(#[from] PlanError),

    /// The container does not start with `AGGSNP1`.
    #[error("bad snapshot magic: expected AGGSNP1")]
    BadMagic,

    /// The container version is not supported by this implementation.
    #[error("unsupported snapshot version {0}")]
    UnsupportedVersion(u16),

    /// The container has flags this implementation does not understand.
    #[error("unsupported snapshot flags {0:#06x}")]
    UnsupportedFlags(u16),

    /// The input ended before a fixed-size or declared region.
    #[error("truncated snapshot {what}: need {need} bytes, have {have}")]
    Truncated {
        /// Region that was being read.
        what: &'static str,
        /// Bytes required.
        need: usize,
        /// Bytes available.
        have: usize,
    },

    /// The declared uncompressed state is larger than the safety cap.
    #[error("snapshot state is {size} bytes, exceeds the {max}-byte maximum")]
    StateTooLarge {
        /// Declared size.
        size: u64,
        /// Hard cap.
        max: usize,
    },

    /// The decompressed state length differs from the header.
    #[error("snapshot declares {declared} state bytes but decompressed to {actual}")]
    LengthMismatch {
        /// Length from the container header.
        declared: u32,
        /// Actual decompressed length.
        actual: usize,
    },

    /// The CRC32C of the uncompressed state does not match.
    #[error("snapshot CRC32C mismatch: stored {stored:#010x}, computed {computed:#010x}")]
    ChecksumMismatch {
        /// Checksum stored in the container.
        stored: u32,
        /// Checksum computed from the decompressed state.
        computed: u32,
    },

    /// zstd compression failed.
    #[error("snapshot compression failed: {0}")]
    Compress(String),

    /// zstd decompression failed.
    #[error("snapshot decompression failed: {0}")]
    Decompress(String),

    /// A blob already exists at the key with different bytes.
    #[error("snapshot blob already exists with different bytes: {0}")]
    BlobExists(String),

    /// A snapshot blob is missing.
    #[error("snapshot blob not found: {0}")]
    NotFound(String),

    /// A manifest snapshot pointer or blob key has the wrong shape.
    #[error("invalid snapshot key: {0}")]
    InvalidKey(String),

    /// The snapshot belongs to another shard.
    #[error("snapshot shard {actual} does not match expected shard {expected}")]
    ShardMismatch {
        /// Shard the caller asked for.
        expected: ShardId,
        /// Shard recorded in the blob.
        actual: ShardId,
    },

    /// The blob's epoch disagrees with the epoch embedded in its key.
    #[error("snapshot epoch {actual} does not match key epoch {expected}")]
    EpochMismatch {
        /// Epoch parsed from the key.
        expected: u64,
        /// Epoch recorded in the blob.
        actual: u64,
    },

    /// The manifest pointer and the blob disagree.
    #[error("manifest snapshot pointer field {field} does not match the blob")]
    PointerMismatch {
        /// Field that disagreed.
        field: &'static str,
    },

    /// The caller-supplied replay application failed.
    #[error("snapshot replay failed: {0}")]
    Replay(String),

    /// Replaying the WAL tail would exceed the configured budget.
    #[error("replay budget exceeded for {kind}: limit {limit}, reached {used}")]
    BudgetExceeded {
        /// Budget dimension.
        kind: BudgetKind,
        /// Configured maximum.
        limit: u64,
        /// Amount reached by this replay.
        used: u64,
    },
}

impl SnapshotError {
    /// True when a manifest compare-and-swap discovered a stale writer.
    #[must_use]
    pub fn is_fenced(&self) -> bool {
        matches!(self, Self::Manifest(ManifestError::Fenced(_)))
    }
}
