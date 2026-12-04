//! Encoding of uploaded WAL objects (`docs/formats/wal.md`).
//!
//! An object is a self-contained, immutable blob:
//!
//! ```text
//! [8]  magic "AGGBWAL1"
//! [u16] version = 1
//! [u16] flags = 0
//! [u32] block_count
//! block * block_count
//!   [u32] compressed_len
//!   [u32] crc32c(compressed payload)
//!   [compressed_len] zstd(payload)
//! footer entries (all blocks, in shard order)
//!   [u64] block_offset      # offset of compressed_len above
//!   [u32] compressed_len
//!   [u32] shard
//!   [u64] seq_min
//!   [u64] seq_max
//!   [u32] record_count
//! [u32] footer_crc32c        # over the entry bytes
//! [u32] footer_len           # entry bytes
//! [u64] footer_offset        # offset of the first footer entry
//! [8]  magic "AGGBWAL1"
//! ```
//!
//! Each block holds records for exactly one shard, sorted by sequence. Blocks
//! are independent zstd frames so a reader can fetch only the blocks it needs.
//!
//! # Footer entry width
//!
//! The format document says "each 32 bytes" next to a field list that sums to
//! 36 bytes. This implementation follows the fields as written (six fields,
//! eight-plus-four-plus-four-plus-eight-plus-eight-plus-four), so an encoded
//! entry is [`FOOTER_ENTRY_LEN`] bytes. See the crate notes for the deviation.

use std::collections::BTreeMap;

use crc32c::crc32c;

use crate::Record;
use crate::codec::encode_record;
use crate::error::WalError;

/// Magic at the start and end of an uploaded WAL object.
pub const OBJECT_MAGIC: [u8; 8] = *b"AGGBWAL1";

/// Uploaded-object format version written by this implementation.
pub const OBJECT_VERSION: u16 = 1;

/// Header flags written by this implementation.
pub const OBJECT_FLAGS: u16 = 0;

/// Size of the object header.
pub const OBJECT_HEADER_LEN: u64 = 16;

/// Bytes preceding a compressed block payload (`compressed_len` + `crc32c`).
pub const BLOCK_PREFIX_LEN: u64 = 8;

/// Encoded size of one footer entry.
///
/// The prose in `docs/formats/wal.md` says 32 bytes, but the six listed fields
/// occupy 36. The field list is authoritative here.
pub const FOOTER_ENTRY_LEN: u32 = 36;

/// Bytes after the entries and before the trailer (`footer_crc32c` +
/// `footer_len`).
pub const FOOTER_SUFFIX_LEN: u64 = 8;

/// Size of the object trailer (`footer_offset` + magic).
pub const OBJECT_TRAILER_LEN: u64 = 16;

/// zstd level used by the uploader. A fixed level keeps output deterministic.
pub const COMPRESSION_LEVEL: i32 = 3;

/// Default uncompressed block target (about 256 KiB).
pub const DEFAULT_TARGET_BLOCK_BYTES: usize = 256 * 1024;

/// Default maximum object size (8 MiB, from the architecture document).
pub const DEFAULT_MAX_OBJECT_BYTES: usize = 8 * 1024 * 1024;

/// Default flush interval in milliseconds.
pub const DEFAULT_FLUSH_INTERVAL_MS: u64 = 250;

/// Default maximum bytes buffered before `submit` applies backpressure.
pub const DEFAULT_MAX_BUFFERED_BYTES: usize = 16 * 1024 * 1024;

/// One footer index entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FooterEntry {
    /// Offset of the block's `compressed_len` field from the start of the object.
    pub block_offset: u64,
    /// Compressed block payload length.
    pub compressed_len: u32,
    /// Shard all records in the block belong to.
    pub shard: u32,
    /// Lowest sequence in the block.
    pub seq_min: u64,
    /// Highest sequence in the block.
    pub seq_max: u64,
    /// Number of records in the block.
    pub record_count: u32,
}

impl FooterEntry {
    /// Encodes this entry into `out` in little-endian order.
    pub fn encode_into(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&self.block_offset.to_le_bytes());
        out.extend_from_slice(&self.compressed_len.to_le_bytes());
        out.extend_from_slice(&self.shard.to_le_bytes());
        out.extend_from_slice(&self.seq_min.to_le_bytes());
        out.extend_from_slice(&self.seq_max.to_le_bytes());
        out.extend_from_slice(&self.record_count.to_le_bytes());
    }

    /// Decodes exactly one footer entry.
    pub fn decode(bytes: &[u8]) -> Result<Self, WalError> {
        if bytes.len() != FOOTER_ENTRY_LEN as usize {
            return Err(WalError::CorruptObject(format!(
                "footer entry is {} bytes, expected {FOOTER_ENTRY_LEN}",
                bytes.len()
            )));
        }
        Ok(Self {
            block_offset: u64::from_le_bytes(bytes[0..8].try_into().expect("checked length")),
            compressed_len: u32::from_le_bytes(bytes[8..12].try_into().expect("checked length")),
            shard: u32::from_le_bytes(bytes[12..16].try_into().expect("checked length")),
            seq_min: u64::from_le_bytes(bytes[16..24].try_into().expect("checked length")),
            seq_max: u64::from_le_bytes(bytes[24..32].try_into().expect("checked length")),
            record_count: u32::from_le_bytes(bytes[32..36].try_into().expect("checked length")),
        })
    }
}

/// Returns the canonical key for an uploaded object.
///
/// `first_seq` is the smallest sequence number in the object, formatted as a
/// zero-padded 20-digit decimal so lexical and numeric order agree.
pub fn object_key(node: &str, incarnation: u64, first_seq: u64) -> String {
    format!("wal/{node}/{incarnation}/{first_seq:020}")
}

/// Builds one uploaded WAL object from `records`.
///
/// Records are grouped by shard, sorted by `seq`, then split into blocks of at
/// most roughly `target_block_bytes` uncompressed bytes. A record larger than
/// the target gets a block of its own, so no record is ever split or dropped.
///
/// The result is deterministic for identical input: shards and records are
/// encoded in a fixed order and zstd runs at a fixed level.
pub fn encode_object(records: &[Record], target_block_bytes: usize) -> Result<Vec<u8>, WalError> {
    let target = target_block_bytes.max(1);

    // Group references by shard. `BTreeMap` gives deterministic shard order.
    let mut by_shard: BTreeMap<u32, Vec<&Record>> = BTreeMap::new();
    for record in records {
        by_shard.entry(record.shard).or_default().push(record);
    }

    struct RawBlock {
        shard: u32,
        payload: Vec<u8>,
        seq_min: u64,
        seq_max: u64,
        record_count: u32,
    }

    let mut raw_blocks: Vec<RawBlock> = Vec::new();
    for (shard, mut shard_records) in by_shard {
        shard_records.sort_by_key(|record| record.seq);

        let mut current: Option<RawBlock> = None;
        for record in shard_records {
            let body = encode_record(record)?;
            let body_len = body.len();

            let start_new = match &current {
                None => true,
                Some(block) => {
                    let would_exceed = block
                        .payload
                        .len()
                        .checked_add(body_len)
                        .is_none_or(|total| total > target);
                    would_exceed || block.record_count == u32::MAX
                }
            };

            if start_new {
                if let Some(block) = current.take() {
                    raw_blocks.push(block);
                }
                current = Some(RawBlock {
                    shard,
                    payload: Vec::with_capacity(body_len),
                    seq_min: record.seq,
                    seq_max: record.seq,
                    record_count: 0,
                });
            }

            let block = current.as_mut().expect("a block was just created");
            block.payload.extend_from_slice(&body);
            block.seq_min = block.seq_min.min(record.seq);
            block.seq_max = block.seq_max.max(record.seq);
            block.record_count = block.record_count.checked_add(1).ok_or_else(|| {
                WalError::ObjectEncoding("too many records in a block".to_owned())
            })?;
        }
        if let Some(block) = current {
            raw_blocks.push(block);
        }
    }

    if raw_blocks.len() > u32::MAX as usize {
        return Err(WalError::ObjectEncoding(
            "too many blocks for one object".to_owned(),
        ));
    }
    let block_count = raw_blocks.len() as u32;

    // Compress independently. Keep the raw metadata alongside the bytes.
    let mut blocks: Vec<(Vec<u8>, u32, u32, u64, u64)> = Vec::with_capacity(raw_blocks.len());
    for block in raw_blocks {
        let compressed =
            zstd::bulk::compress(&block.payload, COMPRESSION_LEVEL).map_err(|error| {
                WalError::ObjectEncoding(format!("zstd compression failed: {error}"))
            })?;
        if compressed.len() > u32::MAX as usize {
            return Err(WalError::ObjectEncoding(format!(
                "compressed block is {} bytes, exceeds u32",
                compressed.len()
            )));
        }
        blocks.push((
            compressed,
            block.shard,
            block.record_count,
            block.seq_min,
            block.seq_max,
        ));
    }

    let mut out = Vec::new();
    out.extend_from_slice(&OBJECT_MAGIC);
    out.extend_from_slice(&OBJECT_VERSION.to_le_bytes());
    out.extend_from_slice(&OBJECT_FLAGS.to_le_bytes());
    out.extend_from_slice(&block_count.to_le_bytes());

    let mut entries: Vec<FooterEntry> = Vec::with_capacity(blocks.len());
    for (compressed, shard, record_count, seq_min, seq_max) in blocks {
        let block_offset = out.len() as u64;
        let compressed_len = compressed.len() as u32;
        out.extend_from_slice(&compressed_len.to_le_bytes());
        out.extend_from_slice(&crc32c(&compressed).to_le_bytes());
        out.extend_from_slice(&compressed);
        entries.push(FooterEntry {
            block_offset,
            compressed_len,
            shard,
            seq_min,
            seq_max,
            record_count,
        });
    }

    let footer_offset = out.len() as u64;
    let entries_start = out.len();
    for entry in &entries {
        entry.encode_into(&mut out);
    }
    let entries_len = out.len() - entries_start;
    let entries_len_u32 = u32::try_from(entries_len)
        .map_err(|_| WalError::ObjectEncoding("footer does not fit in u32".to_owned()))?;

    let footer_crc = crc32c(&out[entries_start..]);
    out.extend_from_slice(&footer_crc.to_le_bytes());
    out.extend_from_slice(&entries_len_u32.to_le_bytes());
    out.extend_from_slice(&footer_offset.to_le_bytes());
    out.extend_from_slice(&OBJECT_MAGIC);

    Ok(out)
}

/// Returns the smallest sequence in `records`, or `None` for an empty slice.
pub fn first_seq(records: &[Record]) -> Option<u64> {
    records.iter().map(|record| record.seq).min()
}
