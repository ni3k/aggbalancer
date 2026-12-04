//! Integration tests for the local WAL.

use std::fs::{self, OpenOptions};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use aggbalancer_core::AckMode;
use aggbalancer_wal::{LocalWal, Record, SeqRange, WalConfig, WalError};

/// A tiny self-cleaning temporary directory, to avoid adding a test dependency.
struct TempDir {
    path: PathBuf,
}

impl TempDir {
    fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock before epoch")
            .as_nanos();
        let path = std::env::temp_dir().join(format!(
            "aggbalancer-wal-test-{}-{}-{}",
            std::process::id(),
            nanos,
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&path).expect("create temp dir");
        Self { path }
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn wal_path(dir: &Path, incarnation: u64) -> PathBuf {
    dir.join(format!("wal-{incarnation}.log"))
}

fn sample_records() -> Vec<Record> {
    vec![
        Record {
            shard: 1,
            seq: 0,
            event_time_ms: 1_700_000_000_000,
            event_id: None,
            payload: b"first".to_vec(),
        },
        Record {
            shard: 2,
            seq: 0,
            event_time_ms: 1_700_000_000_001,
            event_id: Some(b"event-2".to_vec()),
            payload: b"second".to_vec(),
        },
        Record {
            shard: 3,
            seq: 0,
            event_time_ms: 1_700_000_000_002,
            event_id: Some(b"event-3".to_vec()),
            payload: b"third".to_vec(),
        },
    ]
}

fn with_assigned_seqs(records: &[Record], first: u64) -> Vec<Record> {
    records
        .iter()
        .cloned()
        .enumerate()
        .map(|(index, mut record)| {
            record.seq = first + index as u64;
            record
        })
        .collect()
}

#[derive(Debug)]
struct FrameSpan {
    body_start: usize,
    body_len: usize,
}

/// Parses complete frame spans from a WAL file. Used only to corrupt bytes at
/// known positions in a test.
fn frame_spans(path: &Path) -> Vec<FrameSpan> {
    let bytes = fs::read(path).expect("read wal");
    assert!(bytes.len() >= 16, "file has a header");
    let mut offset = 16usize;
    let mut spans = Vec::new();

    while offset + 8 <= bytes.len() {
        let frame_len = u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        let body_start = offset + 8;
        if body_start + frame_len > bytes.len() {
            break;
        }
        spans.push(FrameSpan {
            body_start,
            body_len: frame_len,
        });
        offset = body_start + frame_len;
    }

    spans
}

#[test]
fn round_trips_across_reopen_including_empty_and_max_size() {
    let dir = TempDir::new();
    let config = WalConfig::new()
        .with_max_frame_bytes(4096)
        .with_start_seq(100);
    let incarnation = 7u64;

    // Exactly the maximum frame body: fixed 29 bytes + 4067 payload bytes,
    // already 8-byte aligned.
    let max_payload = vec![0x5a; 4067];
    let records = vec![
        Record {
            shard: 0,
            seq: 123, // ignored by append
            event_time_ms: i64::MIN,
            event_id: None,
            payload: Vec::new(),
        },
        Record {
            shard: 1,
            seq: 0,
            event_time_ms: 0,
            event_id: Some(Vec::new()), // present but empty
            payload: b"empty id".to_vec(),
        },
        Record {
            shard: u32::MAX,
            seq: 0,
            event_time_ms: i64::MAX,
            event_id: None,
            payload: max_payload.clone(),
        },
    ];

    let expected = with_assigned_seqs(&records, 100);

    {
        let mut wal = LocalWal::open(dir.path(), incarnation, config.clone()).unwrap();
        assert_eq!(wal.next_seq(), 100);
        let outcome = wal.append(&records, AckMode::Fsync).unwrap();
        assert_eq!(
            outcome.range,
            Some(SeqRange {
                first: 100,
                last: 102
            })
        );
        assert!(outcome.fsynced);
        assert_eq!(outcome.durable_seq, Some(102));
        assert_eq!(wal.committed_seq(), Some(102));
        assert_eq!(wal.durable_seq(), Some(102));
        // A reader opened while the writer is still alive sees the same records.
        assert_eq!(wal.read_all().unwrap(), expected);
    }

    // Header is exactly the documented one.
    let bytes = fs::read(wal_path(dir.path(), incarnation)).unwrap();
    assert_eq!(&bytes[0..8], b"AGGLWAL1");
    assert_eq!(u16::from_le_bytes(bytes[8..10].try_into().unwrap()), 1);
    assert_eq!(u16::from_le_bytes(bytes[10..12].try_into().unwrap()), 0);
    assert_eq!(u32::from_le_bytes(bytes[12..16].try_into().unwrap()), 0);

    let wal = LocalWal::open(dir.path(), incarnation, config).unwrap();
    assert_eq!(wal.next_seq(), 103);
    assert_eq!(wal.committed_seq(), Some(102));
    let read = wal.read_all().unwrap();
    assert_eq!(read, expected);
    assert_eq!(read[0].payload, Vec::<u8>::new());
    assert_eq!(read[1].event_id, Some(Vec::new()));
    assert_eq!(read[2].payload.len(), 4067);
}

#[test]
fn truncated_final_frame_is_dropped_and_log_stays_appendable() {
    let dir = TempDir::new();
    let config = WalConfig::new();
    let incarnation = 9u64;
    let records = sample_records();
    let expected_first_two = with_assigned_seqs(&records, 0);

    {
        let mut wal = LocalWal::open(dir.path(), incarnation, config.clone()).unwrap();
        wal.append(&records, AckMode::Fsync).unwrap();
    }

    let path = wal_path(dir.path(), incarnation);
    let len = fs::metadata(&path).unwrap().len();
    let spans = frame_spans(&path);
    let expected_valid_end = (spans[1].body_start + spans[1].body_len) as u64;
    // Cut five bytes out of the last frame. It is now a short frame.
    OpenOptions::new()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(len - 5)
        .unwrap();

    let mut wal = LocalWal::open(dir.path(), incarnation, config.clone()).unwrap();
    let read = wal.read_all().unwrap();
    assert_eq!(read, expected_first_two[..2].to_vec());
    assert_eq!(fs::metadata(&path).unwrap().len(), expected_valid_end);

    // The torn record was never a committed frame, so its sequence is free.
    // Appending must still work and continue from max(committed seq) + 1.
    let next = Record::new(4, 123, b"after repair");
    let outcome = wal.append(&[next], AckMode::Fsync).unwrap();
    assert_eq!(outcome.range, Some(SeqRange { first: 2, last: 2 }));

    drop(wal);
    let wal = LocalWal::open(dir.path(), incarnation, config).unwrap();
    let all = wal.read_all().unwrap();
    assert_eq!(all.len(), 3);
    assert_eq!(all[0], expected_first_two[0]);
    assert_eq!(all[1], expected_first_two[1]);
    assert_eq!(all[2].seq, 2);
    assert_eq!(all[2].payload, b"after repair");
}

#[test]
fn corrupted_crc_stops_scan_and_truncates_at_that_record() {
    let dir = TempDir::new();
    let config = WalConfig::new();
    let incarnation = 11u64;
    let records = sample_records();
    let expected = with_assigned_seqs(&records, 0);

    {
        let mut wal = LocalWal::open(dir.path(), incarnation, config.clone()).unwrap();
        wal.append(&records, AckMode::Fsync).unwrap();
    }

    let path = wal_path(dir.path(), incarnation);
    let spans = frame_spans(&path);
    assert_eq!(spans.len(), 3);
    let valid_end = (spans[0].body_start + spans[0].body_len) as u64;

    // Flip the last byte of the second record body. It is padding, but CRC32C
    // covers the whole body, so the frame must be rejected.
    let mut bytes = fs::read(&path).unwrap();
    bytes[spans[1].body_start + spans[1].body_len - 1] ^= 0xff;
    fs::write(&path, &bytes).unwrap();

    let mut wal = LocalWal::open(dir.path(), incarnation, config.clone()).unwrap();
    let read = wal.read_all().unwrap();
    assert_eq!(read, vec![expected[0].clone()]);
    assert_eq!(fs::metadata(&path).unwrap().len(), valid_end);

    // The rest of the corrupted tail is gone and the log can be appended to.
    let outcome = wal
        .append(&[Record::new(5, 77, b"post-corruption")], AckMode::Fsync)
        .unwrap();
    assert_eq!(outcome.range, Some(SeqRange { first: 1, last: 1 }));

    drop(wal);
    let wal = LocalWal::open(dir.path(), incarnation, config).unwrap();
    let all = wal.read_all().unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[0], expected[0]);
    assert_eq!(all[1].seq, 1);
    assert_eq!(all[1].payload, b"post-corruption");
}

#[test]
fn fsync_ack_batch_survives_reopen_after_simulated_kill() {
    let dir = TempDir::new();
    let config = WalConfig::new();
    let incarnation = 13u64;
    let records = sample_records();
    let expected = with_assigned_seqs(&records, 0);

    {
        let mut wal = LocalWal::open(dir.path(), incarnation, config.clone()).unwrap();
        let outcome = wal.append(&records, AckMode::Fsync).unwrap();
        assert!(outcome.fsynced);
        assert_eq!(wal.durable_seq(), Some(2));
        // Dropping without any clean-shutdown handshake simulates a killed
        // process. The fsync'd bytes must still be there.
        std::mem::drop(wal);
    }

    let wal = LocalWal::open(dir.path(), incarnation, config).unwrap();
    assert_eq!(wal.read_all().unwrap(), expected);
    assert_eq!(wal.next_seq(), 3);
}

#[test]
fn upload_ack_without_sync_is_readable_after_clean_reopen() {
    let dir = TempDir::new();
    let config = WalConfig::new();
    let incarnation = 17u64;
    let records = sample_records();
    let expected = with_assigned_seqs(&records, 0);

    {
        let mut wal = LocalWal::open(dir.path(), incarnation, config.clone()).unwrap();
        let outcome = wal.append(&records, AckMode::Upload).unwrap();
        assert!(!outcome.fsynced);
        // No fsync happened, so nothing is known durable in this process.
        assert_eq!(wal.durable_seq(), None);
        std::mem::drop(wal);
    }

    // A clean reopen sees the complete frames in the page cache. This does not
    // weaken the torn-tail rule: after a crash, only complete CRC-valid frames
    // survive and an incomplete upload-ack tail is truncated on reopen.
    let mut wal = LocalWal::open(dir.path(), incarnation, config.clone()).unwrap();
    assert_eq!(wal.read_all().unwrap(), expected);
    assert_eq!(wal.durable_seq(), Some(2));

    let outcome = wal
        .append(&[Record::new(6, 99, b"after reopen")], AckMode::Upload)
        .unwrap();
    assert_eq!(outcome.range, Some(SeqRange { first: 3, last: 3 }));

    drop(wal);
    let wal = LocalWal::open(dir.path(), incarnation, config).unwrap();
    assert_eq!(wal.read_all().unwrap().len(), 4);
}

#[test]
fn upload_ack_does_not_advance_durable_seq() {
    let dir = TempDir::new();
    let config = WalConfig::new();
    let incarnation = 18u64;

    let mut wal = LocalWal::open(dir.path(), incarnation, config).unwrap();
    let synced = wal
        .append(&[Record::new(1, 0, b"synced")], AckMode::Fsync)
        .unwrap();
    assert!(synced.fsynced);
    assert_eq!(synced.durable_seq, Some(0));
    assert_eq!(wal.durable_seq(), Some(0));

    let uploaded = wal
        .append(&[Record::new(1, 1, b"not yet synced")], AckMode::Upload)
        .unwrap();
    assert!(!uploaded.fsynced);
    assert_eq!(uploaded.durable_seq, Some(0));
    assert_eq!(wal.committed_seq(), Some(1));
    assert_eq!(wal.durable_seq(), Some(0));

    // A later explicit sync makes the upload-acknowledged record durable too.
    assert_eq!(wal.sync().unwrap(), Some(1));
    assert_eq!(wal.durable_seq(), Some(1));
}

#[test]
fn random_record_sequences_round_trip_in_order() {
    struct Rng(u64);

    impl Rng {
        fn new(seed: u64) -> Self {
            Self(if seed == 0 {
                0x9e37_79b9_7f4a_7c15
            } else {
                seed
            })
        }

        fn next_u64(&mut self) -> u64 {
            let mut x = self.0;
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            self.0 = x;
            x
        }

        fn below(&mut self, upper: u64) -> u64 {
            self.next_u64() % upper
        }

        fn byte(&mut self) -> u8 {
            (self.next_u64() & 0xff) as u8
        }

        fn bytes(&mut self, len: usize) -> Vec<u8> {
            (0..len).map(|_| self.byte()).collect()
        }
    }

    let dir = TempDir::new();
    let config = WalConfig::new().with_start_seq(3);
    let incarnation = 19u64;
    let mut rng = Rng::new(0xfeed_face_cafe_beef);
    let mut expected = Vec::new();

    {
        let mut wal = LocalWal::open(dir.path(), incarnation, config.clone()).unwrap();

        for _ in 0..120 {
            let batch_len = 1 + rng.below(6) as usize;
            let mut batch = Vec::with_capacity(batch_len);

            for _ in 0..batch_len {
                let event_id = match rng.below(4) {
                    0 => None,
                    _ => {
                        let len = rng.below(9) as usize;
                        Some(rng.bytes(len))
                    }
                };
                let payload_len = rng.below(301) as usize;
                let payload = rng.bytes(payload_len);
                batch.push(Record {
                    shard: rng.next_u64() as u32 % 4096,
                    seq: 0,
                    event_time_ms: rng.next_u64() as i64,
                    event_id,
                    payload,
                });
            }

            let ack_mode = if rng.next_u64() & 1 == 0 {
                AckMode::Fsync
            } else {
                AckMode::Upload
            };
            let first = expected.len() as u64 + config.start_seq;
            let outcome = wal.append(&batch, ack_mode).unwrap();
            assert_eq!(
                outcome.range,
                Some(SeqRange {
                    first,
                    last: first + batch.len() as u64 - 1
                })
            );

            for (index, mut record) in batch.into_iter().enumerate() {
                record.seq = first + index as u64;
                expected.push(record);
            }
        }
    }

    let wal = LocalWal::open(dir.path(), incarnation, config).unwrap();
    assert_eq!(wal.read_all().unwrap(), expected);
    assert_eq!(wal.next_seq(), expected.len() as u64 + 3);

    // read_from is inclusive and returns exactly the suffix.
    for start in [0u64, 1, 7, 50, 200, expected.len() as u64 + 10] {
        let actual: Vec<Record> = wal
            .read_from(start)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        let expected_suffix: Vec<Record> = expected
            .iter()
            .filter(|record| record.seq >= start)
            .cloned()
            .collect();
        assert_eq!(actual, expected_suffix, "read_from({start})");
    }
}

#[test]
fn sequence_allocation_never_reuses_a_committed_number_after_reopen() {
    let dir = TempDir::new();
    let config = WalConfig::new().with_start_seq(50);
    let incarnation = 23u64;

    {
        let mut wal = LocalWal::open(dir.path(), incarnation, config.clone()).unwrap();
        assert_eq!(wal.next_seq(), 50);
        let outcome = wal
            .append(&[Record::new(1, 0, b"one")], AckMode::Upload)
            .unwrap();
        assert_eq!(
            outcome.range,
            Some(SeqRange {
                first: 50,
                last: 50
            })
        );
    }

    {
        let mut wal = LocalWal::open(dir.path(), incarnation, config.clone()).unwrap();
        assert_eq!(wal.next_seq(), 51);
        let outcome = wal
            .append(
                &[Record::new(1, 1, b"two"), Record::new(1, 2, b"three")],
                AckMode::Upload,
            )
            .unwrap();
        assert_eq!(
            outcome.range,
            Some(SeqRange {
                first: 51,
                last: 52
            })
        );
    }

    let wal = LocalWal::open(dir.path(), incarnation, config.clone()).unwrap();
    let seqs: Vec<u64> = wal
        .read_all()
        .unwrap()
        .into_iter()
        .map(|record| record.seq)
        .collect();
    assert_eq!(seqs, vec![50, 51, 52]);
    assert_eq!(wal.next_seq(), 53);

    // A different incarnation is a fresh writer and starts at start_seq.
    let other = LocalWal::open(dir.path(), incarnation + 1, config).unwrap();
    assert_eq!(other.next_seq(), 50);
    assert!(other.read_all().unwrap().is_empty());
}

#[test]
fn oversize_frame_and_batch_are_rejected_before_writing() {
    let dir = TempDir::new();
    let config = WalConfig::new()
        .with_max_frame_bytes(64)
        .with_max_batch_bytes(256);
    let incarnation = 29u64;
    let path = wal_path(dir.path(), incarnation);

    let mut wal = LocalWal::open(dir.path(), incarnation, config).unwrap();
    let header_len = fs::metadata(&path).unwrap().len();
    assert_eq!(header_len, 16);

    // Second record is too large for one frame. Nothing from the batch may be
    // written, including the valid first record.
    let frame_error = wal
        .append(
            &[
                Record::new(1, 0, vec![0u8; 1]),
                Record::new(1, 1, vec![0u8; 100]),
            ],
            AckMode::Fsync,
        )
        .unwrap_err();
    assert!(matches!(frame_error, WalError::FrameTooLarge { .. }));
    assert_eq!(fs::metadata(&path).unwrap().len(), header_len);
    assert_eq!(wal.next_seq(), 0);
    assert!(wal.read_all().unwrap().is_empty());

    // Five valid frames of 56 bytes each total 280 bytes, above the 256-byte
    // batch limit. Each individual frame is still under the 64-byte limit.
    let batch_error = wal
        .append(vec![Record::new(2, 0, vec![0u8; 16]); 5], AckMode::Fsync)
        .unwrap_err();
    assert!(matches!(batch_error, WalError::BatchTooLarge { .. }));
    assert_eq!(fs::metadata(&path).unwrap().len(), header_len);
    assert_eq!(wal.next_seq(), 0);
    assert!(wal.read_all().unwrap().is_empty());

    // An empty batch is valid, writes nothing and performs no fsync.
    let empty = wal.append(&[], AckMode::Fsync).unwrap();
    assert_eq!(empty.range, None);
    assert!(!empty.fsynced);
    assert_eq!(fs::metadata(&path).unwrap().len(), header_len);

    // A valid batch after the failed ones starts at the original sequence.
    let outcome = wal
        .append(&[Record::new(3, 0, vec![0u8; 16])], AckMode::Fsync)
        .unwrap();
    assert_eq!(outcome.range, Some(SeqRange { first: 0, last: 0 }));
    assert!(outcome.fsynced);
    assert_eq!(wal.read_all().unwrap().len(), 1);
}
