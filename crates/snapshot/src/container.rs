//! The `AGGSNP1` snapshot container.
//!
//! ```text
//! [8]  magic "AGGSNP1"
//! [u16] version = 1
//! [u16] flags = 0
//! [u32] shard
//! [u64] epoch                 # owner epoch at capture time
//! [u64] covered_seq           # last WAL sequence fully applied
//! [i64] watermark             # highest event time minus allowed lateness
//! [u32] uncompressed state length
//! [u32] CRC32C of the uncompressed state
//! [..] zstd-compressed state bytes
//! ```
//!
//! The state bytes are exactly [`Engine::snapshot_state`], which is already
//! canonical and sorted. zstd runs at a fixed level, so the encoding is
//! deterministic.

use aggbalancer_core::ShardId;
use aggbalancer_plan::Engine;
use crc32c::crc32c;

use crate::error::SnapshotError;

/// Container magic. The documented string `AGGSNP1` is seven characters, so it
/// is padded with a NUL byte to fill the fixed eight-byte field.
pub const MAGIC: [u8; 8] = *b"AGGSNP1\0";

/// Container version written by this implementation.
pub const VERSION: u16 = 1;

/// Flags written by this implementation.
pub const FLAGS: u16 = 0;

/// Fixed header size, in bytes.
pub const HEADER_LEN: usize = 48;

/// Hard cap on a decompressed state blob.
///
/// This is deliberately far above any plausible shard state in v0 and only
/// exists to bound memory when decoding corrupt or hostile input.
pub const MAX_STATE_BYTES: usize = 512 * 1024 * 1024;

/// zstd level. A fixed level keeps blob bytes reproducible.
pub const COMPRESSION_LEVEL: i32 = 3;

/// Components parsed from a blob key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlobKey {
    /// Shard id.
    pub shard: ShardId,
    /// Owner epoch at capture time.
    pub epoch: u64,
    /// Per-epoch snapshot sequence number.
    pub n: u64,
}

/// Canonical snapshot blob key: `shards/<shard>/snap/<epoch>-<n>`.
#[must_use]
pub fn blob_key(shard: ShardId, epoch: u64, n: u64) -> String {
    format!("shards/{shard}/snap/{epoch}-{n}")
}

/// Parse a canonical snapshot blob key.
///
/// Returns `None` for anything that is not exactly
/// `shards/<u32>/snap/<u64>-<u64>`.
#[must_use]
pub fn parse_blob_key(key: &str) -> Option<BlobKey> {
    let rest = key.strip_prefix("shards/")?;
    let mut parts = rest.split('/');
    let shard = parts.next()?.parse().ok()?;
    if parts.next()? != "snap" {
        return None;
    }
    let name = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let (epoch, n) = name.split_once('-')?;
    if epoch.is_empty() || n.is_empty() {
        return None;
    }
    Some(BlobKey {
        shard,
        epoch: epoch.parse().ok()?,
        n: n.parse().ok()?,
    })
}

/// One shard's aggregation state at a log position.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    shard: ShardId,
    epoch: u64,
    covered_seq: u64,
    watermark: i64,
    state: Vec<u8>,
}

impl Snapshot {
    /// Capture the canonical state of `engine`.
    ///
    /// `watermark` is the highest event time seen minus allowed lateness at the
    /// position the snapshot covers. It is stored for diagnostics and for
    /// callers that do not have the engine available.
    #[must_use]
    pub fn capture(
        shard: ShardId,
        epoch: u64,
        covered_seq: u64,
        watermark: i64,
        engine: &Engine,
    ) -> Self {
        Self {
            shard,
            epoch,
            covered_seq,
            watermark,
            state: engine.snapshot_state(),
        }
    }

    /// Shard this snapshot belongs to.
    #[must_use]
    pub const fn shard(&self) -> ShardId {
        self.shard
    }

    /// Owner epoch at capture time.
    #[must_use]
    pub const fn epoch(&self) -> u64 {
        self.epoch
    }

    /// Last WAL sequence fully applied in this snapshot.
    #[must_use]
    pub const fn covered_seq(&self) -> u64 {
        self.covered_seq
    }

    /// Highest event time seen minus allowed lateness.
    #[must_use]
    pub const fn watermark(&self) -> i64 {
        self.watermark
    }

    /// Uncompressed canonical engine state.
    #[must_use]
    pub fn state_bytes(&self) -> &[u8] {
        &self.state
    }

    /// Restore this snapshot's state into `engine`.
    ///
    /// The engine is not modified when the stored state is malformed.
    pub fn restore_into(&self, engine: &mut Engine) -> Result<(), SnapshotError> {
        engine.restore_state(&self.state)?;
        Ok(())
    }

    /// Encode the container.
    pub fn encode(&self) -> Result<Vec<u8>, SnapshotError> {
        let state_len =
            u32::try_from(self.state.len()).map_err(|_| SnapshotError::StateTooLarge {
                size: self.state.len() as u64,
                max: u32::MAX as usize,
            })?;
        let compressed = zstd::bulk::compress(&self.state, COMPRESSION_LEVEL)
            .map_err(|error| SnapshotError::Compress(error.to_string()))?;

        let mut out = Vec::with_capacity(HEADER_LEN + compressed.len());
        out.extend_from_slice(&MAGIC);
        out.extend_from_slice(&VERSION.to_le_bytes());
        out.extend_from_slice(&FLAGS.to_le_bytes());
        out.extend_from_slice(&self.shard.to_le_bytes());
        out.extend_from_slice(&self.epoch.to_le_bytes());
        out.extend_from_slice(&self.covered_seq.to_le_bytes());
        out.extend_from_slice(&self.watermark.to_le_bytes());
        out.extend_from_slice(&state_len.to_le_bytes());
        out.extend_from_slice(&crc32c(&self.state).to_le_bytes());
        out.extend_from_slice(&compressed);
        Ok(out)
    }

    /// Decode and validate a container.
    pub fn decode(bytes: &[u8]) -> Result<Self, SnapshotError> {
        if bytes.len() < HEADER_LEN {
            return Err(SnapshotError::Truncated {
                what: "header",
                need: HEADER_LEN,
                have: bytes.len(),
            });
        }

        if bytes[0..8] != MAGIC {
            return Err(SnapshotError::BadMagic);
        }
        let version = read_u16(bytes, 8, "version")?;
        if version != VERSION {
            return Err(SnapshotError::UnsupportedVersion(version));
        }
        let flags = read_u16(bytes, 10, "flags")?;
        if flags != FLAGS {
            return Err(SnapshotError::UnsupportedFlags(flags));
        }

        let shard = read_u32(bytes, 12, "shard")?;
        let epoch = read_u64(bytes, 16, "epoch")?;
        let covered_seq = read_u64(bytes, 24, "covered_seq")?;
        let watermark = read_i64(bytes, 32, "watermark")?;
        let state_len = read_u32(bytes, 40, "state length")?;
        let stored_crc = read_u32(bytes, 44, "CRC32C")?;

        let state_len_usize = state_len as usize;
        if state_len_usize > MAX_STATE_BYTES {
            return Err(SnapshotError::StateTooLarge {
                size: u64::from(state_len),
                max: MAX_STATE_BYTES,
            });
        }

        let compressed = &bytes[HEADER_LEN..];
        let state = zstd::bulk::decompress(compressed, state_len_usize)
            .map_err(|error| SnapshotError::Decompress(error.to_string()))?;
        if state.len() != state_len_usize {
            return Err(SnapshotError::LengthMismatch {
                declared: state_len,
                actual: state.len(),
            });
        }
        let computed = crc32c(&state);
        if computed != stored_crc {
            return Err(SnapshotError::ChecksumMismatch {
                stored: stored_crc,
                computed,
            });
        }

        Ok(Self {
            shard,
            epoch,
            covered_seq,
            watermark,
            state,
        })
    }
}

fn read_u16(bytes: &[u8], at: usize, what: &'static str) -> Result<u16, SnapshotError> {
    let slice = bytes.get(at..at + 2).ok_or(SnapshotError::Truncated {
        what,
        need: 2,
        have: bytes.len().saturating_sub(at),
    })?;
    Ok(u16::from_le_bytes([slice[0], slice[1]]))
}

fn read_u32(bytes: &[u8], at: usize, what: &'static str) -> Result<u32, SnapshotError> {
    let slice = bytes.get(at..at + 4).ok_or(SnapshotError::Truncated {
        what,
        need: 4,
        have: bytes.len().saturating_sub(at),
    })?;
    Ok(u32::from_le_bytes([slice[0], slice[1], slice[2], slice[3]]))
}

fn read_u64(bytes: &[u8], at: usize, what: &'static str) -> Result<u64, SnapshotError> {
    let slice = bytes.get(at..at + 8).ok_or(SnapshotError::Truncated {
        what,
        need: 8,
        have: bytes.len().saturating_sub(at),
    })?;
    let mut array = [0u8; 8];
    array.copy_from_slice(slice);
    Ok(u64::from_le_bytes(array))
}

fn read_i64(bytes: &[u8], at: usize, what: &'static str) -> Result<i64, SnapshotError> {
    read_u64(bytes, at, what).map(|value| value as i64)
}
