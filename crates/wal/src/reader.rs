//! Reader for uploaded WAL objects.
//!
//! [`WalObjectReader::open`] fetches the trailer and the footer only. A caller
//! can then read one shard with [`WalObjectReader::read_shard`], which issues
//! range requests for exactly the blocks that contain records for that shard.

use std::io::Read;
use std::sync::Arc;

use aggbalancer_core::ObjectStore;
use crc32c::crc32c;

use crate::Record;
use crate::codec::decode_record;
use crate::error::WalError;
use crate::object::{
    BLOCK_PREFIX_LEN, FOOTER_ENTRY_LEN, FOOTER_SUFFIX_LEN, FooterEntry, OBJECT_MAGIC,
    OBJECT_TRAILER_LEN,
};
use crate::store::ObjectStoreSource;

/// A hard cap on a single decompressed block. It is far above the configured
/// 8 MiB object size but bounds memory use when reading corrupt or hostile
/// input.
const MAX_BLOCK_UNCOMPRESSED: u64 = 512 * 1024 * 1024;

/// An opened uploaded WAL object, with its footer index in memory.
#[derive(Clone)]
pub struct WalObjectReader {
    store: Arc<dyn ObjectStore>,
    key: String,
    file_len: u64,
    footer_offset: u64,
    entries: Vec<FooterEntry>,
}

impl std::fmt::Debug for WalObjectReader {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WalObjectReader")
            .field("key", &self.key)
            .field("file_len", &self.file_len)
            .field("footer_offset", &self.footer_offset)
            .field("entries", &self.entries)
            .finish_non_exhaustive()
    }
}

impl WalObjectReader {
    /// Opens `key` using only a metadata lookup plus the trailer/footer reads.
    ///
    /// The object header and blocks are not touched until a shard is read.
    pub async fn open(
        store: impl ObjectStoreSource,
        key: impl Into<String>,
    ) -> Result<Self, WalError> {
        let store = store.into_object_store();
        let key = key.into();

        // The trait has no "head" operation. A prefix list returns the object
        // metadata (including its size) without downloading the object body.
        let metas = store.list(&key).await?;
        let meta = metas
            .into_iter()
            .find(|meta| meta.key == key)
            .ok_or_else(|| WalError::ObjectNotFound(key.clone()))?;
        let file_len = meta.size;

        let minimum_len = crate::object::OBJECT_HEADER_LEN + FOOTER_SUFFIX_LEN + OBJECT_TRAILER_LEN;
        if file_len < minimum_len {
            return Err(WalError::CorruptObject(format!(
                "object is {file_len} bytes, smaller than the {minimum_len}-byte minimum"
            )));
        }

        let trailer_start = file_len - OBJECT_TRAILER_LEN;
        let trailer = read_exact_range(&store, &key, trailer_start, file_len, "trailer").await?;
        if trailer[8..16] != OBJECT_MAGIC {
            return Err(WalError::CorruptObject(
                "trailer magic is not AGGBWAL1".to_owned(),
            ));
        }
        let footer_offset = read_u64(&trailer, 0, "footer_offset")?;

        if footer_offset < crate::object::OBJECT_HEADER_LEN {
            return Err(WalError::CorruptObject(format!(
                "footer_offset {footer_offset} points inside the header"
            )));
        }
        let footer_end = trailer_start;
        if footer_offset
            .checked_add(FOOTER_SUFFIX_LEN)
            .is_none_or(|end| end > footer_end)
        {
            return Err(WalError::CorruptObject(format!(
                "footer_offset {footer_offset} is outside the object"
            )));
        }

        let footer_bytes =
            read_exact_range(&store, &key, footer_offset, footer_end, "footer").await?;
        if footer_bytes.len() < FOOTER_SUFFIX_LEN as usize {
            return Err(WalError::CorruptObject("truncated footer".to_owned()));
        }

        let suffix = footer_bytes.len() - FOOTER_SUFFIX_LEN as usize;
        let entries_bytes = &footer_bytes[..suffix];
        let footer_crc = read_u32(&footer_bytes, suffix, "footer_crc32c")?;
        let footer_len = read_u32(&footer_bytes, suffix + 4, "footer_len")? as usize;

        if footer_len != entries_bytes.len() {
            return Err(WalError::CorruptObject(format!(
                "footer_len is {footer_len} but the entry region is {} bytes",
                entries_bytes.len()
            )));
        }
        if crc32c(entries_bytes) != footer_crc {
            return Err(WalError::CorruptObject(
                "footer_crc32c does not match the entries".to_owned(),
            ));
        }
        const ENTRY_LEN: usize = FOOTER_ENTRY_LEN as usize;
        if !footer_len.is_multiple_of(ENTRY_LEN) {
            return Err(WalError::CorruptObject(format!(
                "footer length {footer_len} is not a multiple of {FOOTER_ENTRY_LEN}"
            )));
        }

        let mut entries = Vec::with_capacity(footer_len / ENTRY_LEN);
        for chunk in entries_bytes.as_chunks::<ENTRY_LEN>().0 {
            let entry = FooterEntry::decode(chunk)?;
            validate_entry(&entry, footer_offset)?;
            entries.push(entry);
        }

        Ok(Self {
            store,
            key,
            file_len,
            footer_offset,
            entries,
        })
    }

    /// Key of the opened object.
    pub fn key(&self) -> &str {
        &self.key
    }

    /// Total object size in bytes.
    pub fn file_len(&self) -> u64 {
        self.file_len
    }

    /// Offset of the footer entries.
    pub fn footer_offset(&self) -> u64 {
        self.footer_offset
    }

    /// Footer entries, in the order they were written.
    pub fn entries(&self) -> &[FooterEntry] {
        &self.entries
    }

    /// Reads every record for `shard` whose `seq` is at least `from_seq`.
    ///
    /// Only blocks whose footer entry names `shard` (and whose `seq_max` is at
    /// least `from_seq`) are fetched. The result is in ascending sequence
    /// order, as the format requires.
    pub async fn read_shard(&self, shard: u32, from_seq: u64) -> Result<Vec<Record>, WalError> {
        let mut selected: Vec<&FooterEntry> = self
            .entries
            .iter()
            .filter(|entry| entry.shard == shard && entry.seq_max >= from_seq)
            .collect();
        selected.sort_by_key(|entry| (entry.seq_min, entry.block_offset));

        let mut records = Vec::new();
        for entry in selected {
            let block = self.read_block(entry).await?;
            let decoded = decode_block(entry, &block, from_seq)?;
            records.extend(decoded);
        }

        // Blocks are written (and selected) in sequence order. Sorting keeps
        // the API contract even if a producer wrote footer entries differently.
        records.sort_by_key(|record| record.seq);
        Ok(records)
    }

    async fn read_block(&self, entry: &FooterEntry) -> Result<Vec<u8>, WalError> {
        let start = entry.block_offset;
        let end = start
            .checked_add(BLOCK_PREFIX_LEN)
            .and_then(|value| value.checked_add(u64::from(entry.compressed_len)))
            .ok_or_else(|| {
                WalError::CorruptObject("block offset/length overflows u64".to_owned())
            })?;

        if end > self.footer_offset {
            return Err(WalError::CorruptObject(format!(
                "block at {start} ends at {end}, past footer offset {}",
                self.footer_offset
            )));
        }

        let bytes = read_exact_range(&self.store, &self.key, start, end, "block").await?;
        let stored_len = read_u32(&bytes, 0, "block compressed_len")?;
        if stored_len != entry.compressed_len {
            return Err(WalError::CorruptObject(format!(
                "block compressed_len is {stored_len}, footer says {}",
                entry.compressed_len
            )));
        }
        let stored_crc = read_u32(&bytes, 4, "block crc32c")?;
        let compressed = &bytes[BLOCK_PREFIX_LEN as usize..];
        if crc32c(compressed) != stored_crc {
            return Err(WalError::CorruptObject(
                "block crc32c does not match its compressed bytes".to_owned(),
            ));
        }

        decompress_block(compressed)
    }
}

fn validate_entry(entry: &FooterEntry, footer_offset: u64) -> Result<(), WalError> {
    if entry.block_offset < crate::object::OBJECT_HEADER_LEN {
        return Err(WalError::CorruptObject(format!(
            "block offset {} points inside the header",
            entry.block_offset
        )));
    }
    let end = entry
        .block_offset
        .checked_add(BLOCK_PREFIX_LEN)
        .and_then(|value| value.checked_add(u64::from(entry.compressed_len)))
        .ok_or_else(|| {
            WalError::CorruptObject("footer entry block range overflows u64".to_owned())
        })?;
    if end > footer_offset {
        return Err(WalError::CorruptObject(format!(
            "footer entry block ends at {end}, past footer offset {footer_offset}"
        )));
    }
    if entry.seq_min > entry.seq_max {
        return Err(WalError::CorruptObject(format!(
            "footer entry seq_min {} is greater than seq_max {}",
            entry.seq_min, entry.seq_max
        )));
    }
    if entry.record_count == 0 {
        return Err(WalError::CorruptObject(
            "footer entry has zero records".to_owned(),
        ));
    }
    Ok(())
}

fn decode_block(
    entry: &FooterEntry,
    payload: &[u8],
    from_seq: u64,
) -> Result<Vec<Record>, WalError> {
    let mut at = 0usize;
    let mut seen: u32 = 0;
    let mut records = Vec::new();

    while at < payload.len() {
        let record_len = read_u32(payload, at, "block record_len")? as usize;
        if record_len == 0 {
            return Err(WalError::CorruptObject(
                "block contains a zero-length record".to_owned(),
            ));
        }
        let end = at.checked_add(record_len).ok_or_else(|| {
            WalError::CorruptObject("block record length overflows usize".to_owned())
        })?;
        let body = payload.get(at..end).ok_or_else(|| {
            WalError::CorruptObject(format!(
                "block record at {at} claims {record_len} bytes but the block ends at {}",
                payload.len()
            ))
        })?;

        let record = decode_record(body).map_err(|error| {
            WalError::CorruptObject(format!("invalid record inside block: {error}"))
        })?;
        if record.shard != entry.shard {
            return Err(WalError::CorruptObject(format!(
                "block for shard {} contains a record for shard {}",
                entry.shard, record.shard
            )));
        }
        if record.seq < entry.seq_min || record.seq > entry.seq_max {
            return Err(WalError::CorruptObject(format!(
                "record seq {} is outside the footer range {}..={}",
                record.seq, entry.seq_min, entry.seq_max
            )));
        }
        seen = seen
            .checked_add(1)
            .ok_or_else(|| WalError::CorruptObject("block contains too many records".to_owned()))?;
        if record.seq >= from_seq {
            records.push(record);
        }
        at = end;
    }

    if seen != entry.record_count {
        return Err(WalError::CorruptObject(format!(
            "block has {seen} records, footer says {}",
            entry.record_count
        )));
    }

    Ok(records)
}

fn decompress_block(compressed: &[u8]) -> Result<Vec<u8>, WalError> {
    let decoder = zstd::stream::read::Decoder::new(compressed)
        .map_err(|error| WalError::CorruptObject(format!("zstd decoder: {error}")))?;
    let mut limited = decoder.take(MAX_BLOCK_UNCOMPRESSED + 1);
    let mut out = Vec::new();
    limited
        .read_to_end(&mut out)
        .map_err(|error| WalError::CorruptObject(format!("zstd decompression: {error}")))?;
    if out.len() as u64 > MAX_BLOCK_UNCOMPRESSED {
        return Err(WalError::CorruptObject(format!(
            "block decompresses to more than {MAX_BLOCK_UNCOMPRESSED} bytes"
        )));
    }
    Ok(out)
}

async fn read_exact_range(
    store: &Arc<dyn ObjectStore>,
    key: &str,
    start: u64,
    end: u64,
    what: &str,
) -> Result<Vec<u8>, WalError> {
    let bytes = store
        .get_range(key, start, end)
        .await?
        .ok_or_else(|| WalError::ObjectNotFound(key.to_owned()))?;
    let want = end
        .checked_sub(start)
        .ok_or_else(|| WalError::CorruptObject(format!("invalid {what} range")))?;
    if bytes.len() as u64 != want {
        return Err(WalError::CorruptObject(format!(
            "{what} read returned {} bytes, expected {want}",
            bytes.len()
        )));
    }
    Ok(bytes)
}

fn read_u32(bytes: &[u8], at: usize, what: &str) -> Result<u32, WalError> {
    let slice = bytes
        .get(at..at.saturating_add(4))
        .ok_or_else(|| WalError::CorruptObject(format!("truncated {what}")))?;
    Ok(u32::from_le_bytes(
        slice.try_into().expect("slice has four bytes"),
    ))
}

fn read_u64(bytes: &[u8], at: usize, what: &str) -> Result<u64, WalError> {
    let slice = bytes
        .get(at..at.saturating_add(8))
        .ok_or_else(|| WalError::CorruptObject(format!("truncated {what}")))?;
    Ok(u64::from_le_bytes(
        slice.try_into().expect("slice has eight bytes"),
    ))
}
