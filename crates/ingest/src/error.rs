//! Typed ingest failures and their HTTP mapping.
//!
//! The mapping is part of the crate's public contract so the HTTP layer stays a
//! mechanical translation from [`IngestError`] to a status and headers.

use aggbalancer_core::{NodeId, ShardId};
use aggbalancer_wal::WalError;

/// Default `Retry-After` used for transient failures.
pub const DEFAULT_RETRY_AFTER_SECS: u64 = 1;

/// A failed ingest request.
///
/// Malformed input always names the offending line and the byte offset of that
/// line in the request body. Parsing never panics, and a failed batch is never
/// passed to a [`crate::ShardSink`].
#[derive(Debug, thiserror::Error)]
pub enum IngestError {
    #[error("malformed event at line {line}, byte offset {byte_offset}: {message}")]
    MalformedEvent {
        /// One-based line number in the request body.
        line: usize,
        /// Zero-based byte offset of the start of that line.
        byte_offset: usize,
        /// Parser explanation.
        message: String,
    },

    #[error("batch is {bytes} bytes, exceeds the limit of {max_bytes}")]
    BatchTooLarge { bytes: usize, max_bytes: usize },

    #[error("batch has {lines} lines, exceeds the limit of {max_lines}")]
    TooManyLines { lines: usize, max_lines: usize },

    #[error("ingest is under backpressure; retry after {retry_after_secs}s")]
    Backpressure { retry_after_secs: u64 },

    #[error(
        "forwarding loop: shard {shard} is owned by {owner}, but node {node} already \
         received this forwarded request"
    )]
    ForwardingLoop {
        shard: ShardId,
        owner: NodeId,
        node: NodeId,
        retry_after_secs: u64,
    },

    #[error("owner {owner} of shard {shard} has no usable address")]
    OwnerUnavailable {
        shard: ShardId,
        owner: NodeId,
        retry_after_secs: u64,
    },

    #[error("cannot resolve a shard owner: {message}")]
    Placement {
        message: String,
        retry_after_secs: u64,
    },

    #[error("owner forward failed: {message}")]
    ForwardUnavailable {
        message: String,
        retry_after_secs: u64,
    },

    #[error("object store unavailable: {message}")]
    ObjectStoreUnavailable {
        message: String,
        retry_after_secs: u64,
    },

    #[error("shard append failed: {message}")]
    Sink { message: String },

    #[error("invalid ring rules: {message}")]
    InvalidRules { message: String },

    #[error("internal ingest error: {message}")]
    Internal { message: String },
}

impl IngestError {
    /// HTTP status code this error maps to.
    pub fn status_code(&self) -> u16 {
        match self {
            Self::MalformedEvent { .. } => 400,
            Self::BatchTooLarge { .. } | Self::TooManyLines { .. } => 413,
            Self::ForwardingLoop { .. } => 421,
            Self::Backpressure { .. }
            | Self::OwnerUnavailable { .. }
            | Self::Placement { .. }
            | Self::ForwardUnavailable { .. }
            | Self::ObjectStoreUnavailable { .. } => 503,
            Self::Sink { .. } | Self::InvalidRules { .. } | Self::Internal { .. } => 500,
        }
    }

    /// `Retry-After` value in seconds for transient failures.
    pub fn retry_after_secs(&self) -> Option<u64> {
        match self {
            Self::Backpressure { retry_after_secs }
            | Self::ForwardingLoop {
                retry_after_secs, ..
            }
            | Self::OwnerUnavailable {
                retry_after_secs, ..
            }
            | Self::Placement {
                retry_after_secs, ..
            }
            | Self::ForwardUnavailable {
                retry_after_secs, ..
            }
            | Self::ObjectStoreUnavailable {
                retry_after_secs, ..
            } => Some(*retry_after_secs),
            Self::MalformedEvent { .. }
            | Self::BatchTooLarge { .. }
            | Self::TooManyLines { .. }
            | Self::Sink { .. }
            | Self::InvalidRules { .. }
            | Self::Internal { .. } => None,
        }
    }

    /// True when retrying the same request may succeed.
    pub fn is_retryable(&self) -> bool {
        self.retry_after_secs().is_some()
    }

    /// Construct an object-store-unavailable error, the 503 case in
    /// `docs/architecture.md` §10.
    pub fn object_store_unavailable(message: impl Into<String>) -> Self {
        Self::ObjectStoreUnavailable {
            message: message.into(),
            retry_after_secs: DEFAULT_RETRY_AFTER_SECS,
        }
    }

    /// Construct backpressure with the caller's retry hint.
    pub fn backpressure(retry_after_secs: u64) -> Self {
        Self::Backpressure { retry_after_secs }
    }

    /// Construct a generic sink failure.
    pub fn sink(message: impl Into<String>) -> Self {
        Self::Sink {
            message: message.into(),
        }
    }
}

impl From<aggbalancer_core::Error> for IngestError {
    fn from(error: aggbalancer_core::Error) -> Self {
        match error {
            aggbalancer_core::Error::Placement(message) => Self::Placement {
                message,
                retry_after_secs: DEFAULT_RETRY_AFTER_SECS,
            },
            aggbalancer_core::Error::Rule(message) => Self::InvalidRules { message },
            other => Self::Internal {
                message: other.to_string(),
            },
        }
    }
}

impl From<WalError> for IngestError {
    fn from(error: WalError) -> Self {
        match error {
            WalError::Backpressure { .. } => Self::backpressure(DEFAULT_RETRY_AFTER_SECS),
            WalError::Store(_) => Self::object_store_unavailable(error.to_string()),
            WalError::Io(_) | WalError::Poisoned(_) => Self::Sink {
                message: error.to_string(),
            },
            other => Self::Sink {
                message: other.to_string(),
            },
        }
    }
}
