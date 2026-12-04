//! Local append-only WAL implementation.
//!
//! # File layout
//!
//! `wal-<incarnation>.log` starts with the 16-byte header described in
//! `docs/formats/wal.md` (`AGGLWAL1`, version 1, flags 0, reserved 0). It is
//! followed by frames:
//!
//! ```text
//! [u32] frame_len
//! [u32] crc32c(frame body)
//! [frame_len] frame body = one encoded Record
//! ```
//!
//! The CRC is CRC-32C (Castagnoli), not CRC-32/ISO-HDLC.
//!
//! # Single-writer semantics
//!
//! A `LocalWal` assumes one writer for one incarnation. It takes no lock file;
//! the caller must ensure no other process or `LocalWal` instance opens the same
//! `wal-<incarnation>.log` for writing. Incarnations are the fencing mechanism
//! at the cluster level, so a new writer uses a new incarnation.
//!
//! # Sequence allocation
//!
//! `append` ignores the `seq` field of the supplied records, assigns strictly
//! increasing sequence numbers starting at `next_seq`, and returns the assigned
//! range. On open, the next sequence is `max(seq) + 1` over the committed frames
//! in the file, or [`WalConfig::start_seq`] for a fresh (record-less) file.
//!
//! A frame that is torn or has a bad CRC was never a committed record under
//! fsync acknowledgement. Its sequence number may therefore be allocated again
//! after reopen; sequence numbers of committed records are never reused.
//!
//! # Durability and torn tails
//!
//! With [`AckMode::Fsync`], one `sync_data` call is made after all frames of a
//! batch have been written. With [`AckMode::Upload`] no fsync is made: the
//! records are readable after a clean reopen because they are in the operating
//! system's page cache, but a process or machine crash may lose them.
//!
//! On reopen the file is scanned from the header. Scanning stops at the first
//! short frame, CRC mismatch, structurally invalid record, or non-increasing
//! sequence. The file is truncated at that point. This is the torn-tail rule:
//! only complete, CRC-valid frames at the front of the file are committed, and
//! a partially written record is never resurrected. Under upload
//! acknowledgement the lost tail is re-ingested through the normal write path
//! and deduplicated by event id.

use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use aggbalancer_core::{AckMode, Incarnation};
use crc32c::crc32c;

use crate::Record;
use crate::codec::{decode_record, encode_record_with_seq, encoded_len};
use crate::error::WalError;

/// Local WAL header magic.
pub const HEADER_MAGIC: [u8; 8] = *b"AGGLWAL1";

/// Local WAL format version written by this implementation.
pub const HEADER_VERSION: u16 = 1;

/// Header flags written by this implementation.
pub const HEADER_FLAGS: u16 = 0;

/// Reserved header field written by this implementation.
pub const HEADER_RESERVED: u32 = 0;

/// Size of the local WAL header.
pub const HEADER_LEN: u64 = 16;

/// Size of a frame prefix (`frame_len` plus `crc32c`).
pub const FRAME_PREFIX_LEN: u64 = 8;

/// Configuration for a [`LocalWal`].
///
/// Sizes are checked before any bytes of a batch are written.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalConfig {
    /// Maximum encoded frame body (`record_len`), including record padding.
    ///
    /// Must be large enough to hold the largest record the caller intends to
    /// write. The smallest possible body is 32 bytes.
    pub max_frame_bytes: usize,

    /// Maximum total encoded batch size: the sum of all frame bodies plus the
    /// eight-byte prefix for each frame.
    pub max_batch_bytes: usize,

    /// First sequence number used when a fresh file has no records. An existing
    /// file always resumes at `max(seq) + 1`.
    pub start_seq: u64,
}

impl Default for WalConfig {
    fn default() -> Self {
        Self {
            // A frame larger than the documented 8 MiB upload flush is almost
            // certainly a caller bug. Both limits are deliberately generous and
            // configurable.
            max_frame_bytes: 16 * 1024 * 1024,
            max_batch_bytes: 64 * 1024 * 1024,
            start_seq: 0,
        }
    }
}

impl WalConfig {
    /// Returns the default configuration.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the maximum encoded frame body size.
    pub fn with_max_frame_bytes(mut self, max_frame_bytes: usize) -> Self {
        self.max_frame_bytes = max_frame_bytes;
        self
    }

    /// Sets the maximum total encoded batch size.
    pub fn with_max_batch_bytes(mut self, max_batch_bytes: usize) -> Self {
        self.max_batch_bytes = max_batch_bytes;
        self
    }

    /// Sets the first sequence number for a fresh file.
    pub fn with_start_seq(mut self, start_seq: u64) -> Self {
        self.start_seq = start_seq;
        self
    }
}

/// Inclusive range of sequence numbers assigned to a batch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SeqRange {
    /// First assigned sequence.
    pub first: u64,
    /// Last assigned sequence, inclusive.
    pub last: u64,
}

impl SeqRange {
    /// Number of sequences in the range.
    pub fn count(&self) -> u64 {
        self.last.saturating_sub(self.first).saturating_add(1)
    }
}

/// Result of a successful [`LocalWal::append`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct AppendOutcome {
    /// Assigned sequence range, or `None` for an empty batch.
    pub range: Option<SeqRange>,
    /// True when the batch was written under [`AckMode::Fsync`] and the single
    /// `sync_data` call succeeded.
    pub fsynced: bool,
    /// Highest sequence known to be durable after the append.
    pub durable_seq: Option<u64>,
}

/// A single append-only local WAL file.
///
/// See the module documentation for the format, single-writer assumption and
/// durability rules.
#[derive(Debug)]
pub struct LocalWal {
    dir: PathBuf,
    path: PathBuf,
    incarnation: Incarnation,
    config: WalConfig,
    file: File,
    committed_seq: Option<u64>,
    durable_seq: Option<u64>,
    next_seq: u64,
    sequence_exhausted: bool,
    poisoned: Option<String>,
}

impl LocalWal {
    /// Opens (or creates) `wal-<incarnation>.log` in `dir`.
    ///
    /// The directory is created if necessary. An existing file is scanned from
    /// the header; a torn or invalid tail is truncated. On a fresh file the
    /// first sequence is `config.start_seq`; otherwise it is `max(seq) + 1`.
    pub fn open(
        dir: impl AsRef<Path>,
        incarnation: impl Into<Incarnation>,
        config: WalConfig,
    ) -> Result<Self, WalError> {
        let dir = dir.as_ref().to_path_buf();
        fs::create_dir_all(&dir)?;

        let incarnation = incarnation.into();
        let path = dir.join(format!("wal-{}.log", incarnation.0));

        let mut file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(&path)?;

        let len = file.metadata()?.len();
        let last_seq = if len < HEADER_LEN {
            // Either a new file or a header torn by a crash. There are no
            // records to preserve, so start the file cleanly.
            if len > 0 {
                file.set_len(0)?;
            }
            file.seek(SeekFrom::Start(0))?;
            file.write_all(&header_bytes())?;
            file.sync_data()?;
            None
        } else {
            let mut header = [0u8; HEADER_LEN as usize];
            if !read_exact_or_eof(&mut file, 0, &mut header)? {
                return Err(WalError::InvalidHeader("header disappeared".to_owned()));
            }
            validate_header(&header)?;

            let (valid_end, last_seq) = scan_file(&mut file, len)?;
            if valid_end < len {
                file.set_len(valid_end)?;
                file.seek(SeekFrom::Start(valid_end))?;
                // Truncation is metadata that must survive a crash for the torn
                // tail not to reappear. This is not part of the per-batch fsync.
                file.sync_data()?;
            } else {
                file.seek(SeekFrom::Start(valid_end))?;
            }
            last_seq
        };

        let (next_seq, sequence_exhausted) = match last_seq {
            Some(seq) if seq == u64::MAX => (u64::MAX, true),
            Some(seq) => (seq + 1, false),
            None => (config.start_seq, false),
        };

        Ok(Self {
            dir,
            path,
            incarnation,
            config,
            file,
            committed_seq: last_seq,
            // All complete frames found by the scan are present on disk. We
            // cannot know which were fsynced before a previous crash, but they
            // are readable now, so they are the durable starting point.
            durable_seq: last_seq,
            next_seq,
            sequence_exhausted,
            poisoned: None,
        })
    }

    /// Appends one batch and returns the assigned sequence range.
    ///
    /// The entire batch is validated and encoded before the first byte is
    /// written, so a validation error never leaves a partial batch on disk. The
    /// `seq` fields of the supplied records are ignored and replaced with
    /// allocated sequences.
    ///
    /// [`AckMode::Fsync`] performs exactly one `sync_data` call after the whole
    /// batch. [`AckMode::Upload`] performs none.
    pub fn append<B>(&mut self, batch: B, ack_mode: AckMode) -> Result<AppendOutcome, WalError>
    where
        B: AsRef<[Record]>,
    {
        let batch = batch.as_ref();
        if let Some(reason) = &self.poisoned {
            return Err(WalError::Poisoned(reason.clone()));
        }

        // Validate every record and the combined batch size before allocating
        // sequences or writing anything.
        let mut total: u64 = 0;
        for record in batch {
            let body_len = encoded_len(record)?;
            if body_len > self.config.max_frame_bytes {
                return Err(WalError::FrameTooLarge {
                    size: body_len,
                    max: self.config.max_frame_bytes,
                });
            }
            let frame_len =
                FRAME_PREFIX_LEN
                    .checked_add(body_len as u64)
                    .ok_or(WalError::BatchTooLarge {
                        size: u64::MAX,
                        max: self.config.max_batch_bytes,
                    })?;
            total = total
                .checked_add(frame_len)
                .ok_or(WalError::BatchTooLarge {
                    size: u64::MAX,
                    max: self.config.max_batch_bytes,
                })?;
            if total > self.config.max_batch_bytes as u64 {
                return Err(WalError::BatchTooLarge {
                    size: total,
                    max: self.config.max_batch_bytes,
                });
            }
        }

        if batch.is_empty() {
            return Ok(AppendOutcome {
                range: None,
                fsynced: false,
                durable_seq: self.durable_seq,
            });
        }

        if self.sequence_exhausted {
            return Err(WalError::SequenceExhausted);
        }

        let first = self.next_seq;
        let count = batch.len() as u64;
        let last = first
            .checked_add(count - 1)
            .ok_or(WalError::SequenceExhausted)?;

        // Encode the whole batch into one buffer. Validation above guarantees
        // these allocations and additions cannot fail.
        let mut buffer = Vec::with_capacity(total as usize);
        for (index, record) in batch.iter().enumerate() {
            let seq = first + index as u64;
            let body = encode_record_with_seq(record, seq)?;
            debug_assert!(body.len() <= self.config.max_frame_bytes);
            buffer.extend_from_slice(&(body.len() as u32).to_le_bytes());
            buffer.extend_from_slice(&crc32c(&body).to_le_bytes());
            buffer.extend_from_slice(&body);
        }
        debug_assert_eq!(buffer.len() as u64, total);

        let start_offset = self.file.seek(SeekFrom::End(0))?;
        if let Err(write_error) = self.file.write_all(&buffer) {
            // Best-effort rollback. If it fails, refuse future writes rather
            // than risk reusing sequences after a partially visible batch.
            match self.file.set_len(start_offset) {
                Ok(()) => {
                    let _ = self.file.seek(SeekFrom::End(0));
                }
                Err(rollback_error) => {
                    self.poisoned = Some(format!(
                        "write failed ({write_error}); rollback failed ({rollback_error})"
                    ));
                }
            }
            return Err(WalError::Io(write_error));
        }

        // The bytes are in the file. Advance the sequence allocator even if the
        // following fsync fails; reusing these numbers would create duplicates.
        self.committed_seq = Some(last);
        if last == u64::MAX {
            self.sequence_exhausted = true;
        } else {
            self.next_seq = last + 1;
        }

        let fsynced = if ack_mode == AckMode::Fsync {
            self.file.sync_data()?;
            self.durable_seq = Some(last);
            true
        } else {
            false
        };

        Ok(AppendOutcome {
            range: Some(SeqRange { first, last }),
            fsynced,
            durable_seq: self.durable_seq,
        })
    }

    /// Syncs all bytes written so far and advances [`Self::durable_seq`].
    ///
    /// Normal callers do not need this: [`Self::append`] does it for
    /// [`AckMode::Fsync`]. It is useful for an uploader that wants to make
    /// upload-acknowledged records durable in the background.
    pub fn sync(&mut self) -> Result<Option<u64>, WalError> {
        self.file.sync_data()?;
        if self.committed_seq.is_some() {
            self.durable_seq = self.committed_seq;
        }
        Ok(self.durable_seq)
    }

    /// Opens an iterator over records with `seq >= start_seq`.
    ///
    /// The iterator sees the file as it was when this method was called. It
    /// stops at a short frame or CRC mismatch, as the format requires.
    pub fn read_from(&self, start_seq: u64) -> Result<RecordIter, WalError> {
        let mut file = File::open(&self.path)?;
        let file_len = file.metadata()?.len();
        let mut finished = false;

        if file_len < HEADER_LEN {
            finished = true;
        } else {
            let mut header = [0u8; HEADER_LEN as usize];
            if !read_exact_or_eof(&mut file, 0, &mut header)? {
                return Err(WalError::InvalidHeader("header disappeared".to_owned()));
            }
            validate_header(&header)?;
        }

        Ok(RecordIter {
            file,
            offset: HEADER_LEN,
            file_len,
            start_seq,
            finished,
        })
    }

    /// Reads every committed record in the file, in sequence order.
    pub fn read_all(&self) -> Result<Vec<Record>, WalError> {
        self.records_from(0)
    }

    /// Collects records with `seq >= start_seq` into a vector.
    ///
    /// This is a convenience wrapper around [`Self::read_from`].
    pub fn records_from(&self, start_seq: u64) -> Result<Vec<Record>, WalError> {
        self.read_from(start_seq)?.collect()
    }

    /// Directory containing the active file.
    pub fn dir(&self) -> &Path {
        &self.dir
    }

    /// Path of the active file.
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Incarnation this file belongs to.
    pub fn incarnation(&self) -> Incarnation {
        self.incarnation
    }

    /// Configuration this WAL was opened with.
    pub fn config(&self) -> &WalConfig {
        &self.config
    }

    /// Next sequence that will be assigned, unless the sequence space is
    /// exhausted.
    pub fn next_seq(&self) -> u64 {
        self.next_seq
    }

    /// Highest sequence written to the file by this instance or found on open.
    pub fn committed_seq(&self) -> Option<u64> {
        self.committed_seq
    }

    /// Highest sequence known to be fsynced (or present on disk after reopen).
    pub fn durable_seq(&self) -> Option<u64> {
        self.durable_seq
    }

    /// True if an unrecoverable I/O failure left the file in an unknown state.
    pub fn is_poisoned(&self) -> bool {
        self.poisoned.is_some()
    }
}

/// Iterator over committed local-WAL records.
///
/// Yields `Result<Record, WalError>` items. A short frame or CRC mismatch ends
/// the iteration with `None` (the format defines that as the end of the readable
/// log). A structurally invalid record yields one error and then ends.
#[derive(Debug)]
pub struct RecordIter {
    file: File,
    offset: u64,
    file_len: u64,
    start_seq: u64,
    finished: bool,
}

impl Iterator for RecordIter {
    type Item = Result<Record, WalError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }

        loop {
            let body_start = match self.offset.checked_add(FRAME_PREFIX_LEN) {
                Some(value) => value,
                None => {
                    self.finished = true;
                    return None;
                }
            };
            if body_start > self.file_len {
                self.finished = true;
                return None;
            }

            let mut prefix = [0u8; FRAME_PREFIX_LEN as usize];
            match read_exact_or_eof(&mut self.file, self.offset, &mut prefix) {
                Ok(true) => {}
                Ok(false) => {
                    self.finished = true;
                    return None;
                }
                Err(error) => {
                    self.finished = true;
                    return Some(Err(error));
                }
            }

            let frame_len = u32::from_le_bytes([prefix[0], prefix[1], prefix[2], prefix[3]]) as u64;
            let expected_crc = u32::from_le_bytes([prefix[4], prefix[5], prefix[6], prefix[7]]);
            if frame_len == 0 {
                self.finished = true;
                return None;
            }

            let end = match body_start.checked_add(frame_len) {
                Some(value) => value,
                None => {
                    self.finished = true;
                    return None;
                }
            };
            if end > self.file_len {
                self.finished = true;
                return None;
            }

            let mut body = vec![0u8; frame_len as usize];
            match read_exact_or_eof(&mut self.file, body_start, &mut body) {
                Ok(true) => {}
                Ok(false) => {
                    self.finished = true;
                    return None;
                }
                Err(error) => {
                    self.finished = true;
                    return Some(Err(error));
                }
            }

            if crc32c(&body) != expected_crc {
                // The format says a CRC mismatch is the end of the readable log.
                self.finished = true;
                return None;
            }

            let record = match decode_record(&body) {
                Ok(record) => record,
                Err(error) => {
                    self.finished = true;
                    return Some(Err(error));
                }
            };

            self.offset = end;
            if record.seq >= self.start_seq {
                return Some(Ok(record));
            }
        }
    }
}

fn header_bytes() -> [u8; HEADER_LEN as usize] {
    let mut header = [0u8; HEADER_LEN as usize];
    header[0..8].copy_from_slice(&HEADER_MAGIC);
    header[8..10].copy_from_slice(&HEADER_VERSION.to_le_bytes());
    header[10..12].copy_from_slice(&HEADER_FLAGS.to_le_bytes());
    header[12..16].copy_from_slice(&HEADER_RESERVED.to_le_bytes());
    header
}

fn validate_header(header: &[u8]) -> Result<(), WalError> {
    if header.len() != HEADER_LEN as usize {
        return Err(WalError::InvalidHeader(format!(
            "expected {HEADER_LEN} header bytes, got {}",
            header.len()
        )));
    }
    if header[0..8] != HEADER_MAGIC {
        return Err(WalError::InvalidHeader(format!(
            "bad magic {:?}",
            &header[0..8]
        )));
    }
    let version = u16::from_le_bytes([header[8], header[9]]);
    if version != HEADER_VERSION {
        return Err(WalError::InvalidHeader(format!(
            "unsupported version {version}, expected {HEADER_VERSION}"
        )));
    }
    let flags = u16::from_le_bytes([header[10], header[11]]);
    if flags != HEADER_FLAGS {
        return Err(WalError::InvalidHeader(format!(
            "unsupported flags 0x{flags:04x}"
        )));
    }
    let reserved = u32::from_le_bytes([header[12], header[13], header[14], header[15]]);
    if reserved != HEADER_RESERVED {
        return Err(WalError::InvalidHeader(format!(
            "reserved field is {reserved}, expected {HEADER_RESERVED}"
        )));
    }
    Ok(())
}

/// Reads exactly `buf.len()` bytes at `offset`.
///
/// Returns `Ok(false)` for a clean EOF before any byte is read, and also for a
/// short read. Short reads are how the format represents a torn tail.
fn read_exact_or_eof(file: &mut File, offset: u64, buf: &mut [u8]) -> Result<bool, WalError> {
    file.seek(SeekFrom::Start(offset))?;
    match file.read_exact(buf) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == ErrorKind::UnexpectedEof => Ok(false),
        Err(error) => Err(WalError::Io(error)),
    }
}

/// Scans complete frames from the start and returns the first invalid offset
/// plus the highest sequence seen.
fn scan_file(file: &mut File, len: u64) -> Result<(u64, Option<u64>), WalError> {
    let mut offset = HEADER_LEN;
    let mut last_seq = None;

    while let Some(body_start) = offset.checked_add(FRAME_PREFIX_LEN) {
        if body_start > len {
            break;
        }

        let mut prefix = [0u8; FRAME_PREFIX_LEN as usize];
        if !read_exact_or_eof(file, offset, &mut prefix)? {
            break;
        }

        let frame_len = u32::from_le_bytes([prefix[0], prefix[1], prefix[2], prefix[3]]) as u64;
        let expected_crc = u32::from_le_bytes([prefix[4], prefix[5], prefix[6], prefix[7]]);
        if frame_len == 0 {
            break;
        }

        let end = match body_start.checked_add(frame_len) {
            Some(value) => value,
            None => break,
        };
        if end > len {
            break;
        }

        let mut body = vec![0u8; frame_len as usize];
        if !read_exact_or_eof(file, body_start, &mut body)? {
            break;
        }
        if crc32c(&body) != expected_crc {
            break;
        }

        let record = match decode_record(&body) {
            Ok(record) => record,
            // A structurally invalid record is treated as the end of the
            // readable log, like a short frame.
            Err(_) => break,
        };

        if let Some(previous) = last_seq
            && record.seq <= previous
        {
            break;
        }
        last_seq = Some(record.seq);
        offset = end;
    }

    Ok((offset, last_seq))
}
