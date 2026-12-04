//! Integration tests for the snapshot container, policy, commits and recovery.

use std::sync::{Arc, Mutex};

use aggbalancer_core::object_store::StoreResult;
use aggbalancer_core::{
    AckMode, Incarnation, NodeId, Object, ObjectMeta, ObjectStore, PutOutcome, ShardId,
};
use aggbalancer_manifest::{ManifestStore, SnapshotPointer, seal_key};
use aggbalancer_objstore::MemoryStore;
use aggbalancer_plan::{
    AggregateSpec, CompiledPlan, Engine, Event, Expr, GroupKey, Plan, Row, Value,
};
use aggbalancer_snapshot::{
    HEADER_LEN, RecoveryConfig, Snapshot, SnapshotError, SnapshotPolicy, SnapshotStore, blob_key,
    commit_snapshot, recover, recover_into,
};
use aggbalancer_wal::{Record, Uploader, UploaderConfig, WalObjectReader, object_key};
use async_trait::async_trait;

const SHARD: ShardId = 7;
const NODE: &str = "n1";
const INCARNATION: u64 = 1;

fn test_plan() -> CompiledPlan {
    Plan::builder("requests")
        .tumbling(60_000)
        .aggregate(
            vec![GroupKey::new("route", Expr::column("route"))],
            vec![
                AggregateSpec::count_all("n"),
                AggregateSpec::sum("total", Expr::column("latency_ms")),
            ],
        )
        .sink("routes")
        .compile()
        .expect("test plan is valid")
}

fn event(time_ms: i64, route: &str, latency: i64) -> Event {
    let mut row = Row::new();
    row.insert("route".to_owned(), Value::Str(route.to_owned()));
    row.insert("latency_ms".to_owned(), Value::Int(latency));
    Event::new(time_ms, row)
}

fn sample_events() -> Vec<(i64, &'static str, i64)> {
    (0..10)
        .map(|index| {
            (
                1_000 + index * 1_000,
                if index % 2 == 0 { "alpha" } else { "beta" },
                10 + index,
            )
        })
        .collect()
}

fn sample_records() -> Vec<Record> {
    sample_events()
        .into_iter()
        .enumerate()
        .map(|(index, (time_ms, route, latency))| Record {
            shard: SHARD,
            seq: index as u64,
            event_time_ms: time_ms,
            event_id: Some(format!("event-{index}").into_bytes()),
            payload: format!("{route}\u{1f}{latency}").into_bytes(),
        })
        .collect()
}

fn apply_record(engine: &mut Engine, record: &Record) -> Result<(), SnapshotError> {
    let text = std::str::from_utf8(&record.payload)
        .map_err(|error| SnapshotError::Replay(error.to_string()))?;
    let (route, latency) = text
        .split_once('\u{1f}')
        .ok_or_else(|| SnapshotError::Replay("test payload has no separator".to_owned()))?;
    let latency = latency
        .parse::<i64>()
        .map_err(|error| SnapshotError::Replay(error.to_string()))?;
    engine.push(event(record.event_time_ms, route, latency))?;
    Ok(())
}

fn capture_sample() -> Snapshot {
    let mut engine = Engine::new(test_plan());
    for (time_ms, route, latency) in sample_events() {
        engine
            .push(event(time_ms, route, latency))
            .expect("sample event is valid");
    }
    Snapshot::capture(SHARD, 9, 4, engine.watermark().unwrap_or_default(), &engine)
}

#[tokio::test]
async fn encode_decode_round_trip_and_deterministic_capture() {
    let mut first = Engine::new(test_plan());
    let mut second = Engine::new(test_plan());
    let events = sample_events();

    for (time_ms, route, latency) in &events[..5] {
        first
            .push(event(*time_ms, route, *latency))
            .expect("sample event is valid");
        second
            .push(event(*time_ms, route, *latency))
            .expect("sample event is valid");
    }
    for (time_ms, route, latency) in &events[5..] {
        first
            .push(event(*time_ms, route, *latency))
            .expect("sample event is valid");
        second
            .push(event(*time_ms, route, *latency))
            .expect("sample event is valid");
    }
    assert_eq!(first.snapshot_state(), second.snapshot_state());

    let left = Snapshot::capture(SHARD, 9, 9, first.watermark().unwrap(), &first);
    let right = Snapshot::capture(SHARD, 9, 9, second.watermark().unwrap(), &second);
    let left_bytes = left.encode().expect("encode");
    let right_bytes = right.encode().expect("encode");

    assert_eq!(
        left_bytes, right_bytes,
        "equal state must encode identically"
    );
    assert_eq!(&left_bytes[..7], b"AGGSNP1");

    let decoded = Snapshot::decode(&left_bytes).expect("decode");
    assert_eq!(decoded, left);
    assert_eq!(decoded.shard(), SHARD);
    assert_eq!(decoded.epoch(), 9);
    assert_eq!(decoded.covered_seq(), 9);
    assert_eq!(decoded.watermark(), first.watermark().unwrap());
    assert_eq!(decoded.state_bytes(), first.snapshot_state());
    assert_eq!(decoded.encode().expect("re-encode"), left_bytes);

    let mut restored = Engine::new(test_plan());
    decoded.restore_into(&mut restored).expect("restore");
    assert_eq!(restored.snapshot_state(), first.snapshot_state());
}

#[test]
fn decode_rejects_bad_magic_version_flags_length_and_crc() {
    let bytes = capture_sample().encode().expect("encode");

    let mut bad_magic = bytes.clone();
    bad_magic[0] ^= 0xff;
    assert!(matches!(
        Snapshot::decode(&bad_magic),
        Err(SnapshotError::BadMagic)
    ));

    let mut bad_version = bytes.clone();
    bad_version[8..10].copy_from_slice(&2u16.to_le_bytes());
    assert!(matches!(
        Snapshot::decode(&bad_version),
        Err(SnapshotError::UnsupportedVersion(2))
    ));

    let mut bad_flags = bytes.clone();
    bad_flags[10..12].copy_from_slice(&1u16.to_le_bytes());
    assert!(matches!(
        Snapshot::decode(&bad_flags),
        Err(SnapshotError::UnsupportedFlags(1))
    ));

    assert!(matches!(
        Snapshot::decode(&bytes[..HEADER_LEN - 1]),
        Err(SnapshotError::Truncated { .. })
    ));

    let mut bad_crc = bytes.clone();
    let stored = u32::from_le_bytes(bad_crc[44..48].try_into().expect("four bytes"));
    bad_crc[44..48].copy_from_slice(&(stored ^ 1).to_le_bytes());
    assert!(matches!(
        Snapshot::decode(&bad_crc),
        Err(SnapshotError::ChecksumMismatch { .. })
    ));

    let mut bad_payload = bytes.clone();
    bad_payload.truncate(HEADER_LEN + 4);
    assert!(matches!(
        Snapshot::decode(&bad_payload),
        Err(SnapshotError::Decompress(_)) | Err(SnapshotError::LengthMismatch { .. })
    ));

    let mut trailing = bytes.clone();
    trailing.extend_from_slice(b"junk");
    assert!(
        Snapshot::decode(&trailing).is_err(),
        "trailing compressed bytes must be rejected"
    );
}

#[test]
fn corrupted_snapshot_never_panics() {
    let bytes = capture_sample().encode().expect("encode");
    let mut corrupted = bytes;
    corrupted[44] ^= 0x7f;
    let outcome = std::panic::catch_unwind(|| Snapshot::decode(&corrupted));
    assert!(outcome.is_ok(), "decode must not panic");
    assert!(outcome.expect("not panicked").is_err());
}

#[test]
fn policy_fires_on_size_and_time_but_not_on_unchanged_shards() {
    let policy = SnapshotPolicy::default();
    assert_eq!(policy.max_log_bytes, 64 * 1024 * 1024);
    assert_eq!(policy.max_interval_ms, 60_000);

    assert!(policy.should_snapshot(policy.max_log_bytes + 1, 0, true));
    assert!(policy.should_snapshot(0, policy.max_interval_ms, true));
    assert!(!policy.should_snapshot(policy.max_log_bytes + 1, policy.max_interval_ms, false));
    assert!(!policy.should_snapshot(policy.max_log_bytes, 1, true));
    assert!(!policy.should_snapshot(1, policy.max_interval_ms - 1, true));

    let custom = SnapshotPolicy::new(10, 20);
    assert!(custom.should_snapshot(11, 0, true));
    assert!(custom.should_snapshot(0, 20, true));
    assert!(!custom.should_snapshot(10, 19, true));
}

#[tokio::test]
async fn commit_snapshot_succeeds_for_owner_and_fences_stale_epoch() {
    let store = MemoryStore::new();
    let manifests = ManifestStore::new(store.clone());

    let claimed = manifests
        .claim(SHARD, NODE, INCARNATION)
        .await
        .expect("claim");
    assert_eq!(claimed.epoch, 1);

    let pointer = SnapshotPointer {
        key: blob_key(SHARD, claimed.epoch, 0),
        covered_seq: 4,
        covered_offset: 0,
    };
    let committed = commit_snapshot(
        &manifests,
        SHARD,
        NODE,
        INCARNATION,
        claimed.epoch,
        pointer.clone(),
    )
    .await
    .expect("current owner commits");
    assert_eq!(committed.epoch, 2);
    assert_eq!(committed.snapshot, Some(pointer));

    let stale = commit_snapshot(
        &manifests,
        SHARD,
        NODE,
        INCARNATION,
        claimed.epoch,
        SnapshotPointer {
            key: blob_key(SHARD, claimed.epoch, 1),
            covered_seq: 5,
            covered_offset: 0,
        },
    )
    .await
    .expect_err("stale epoch is fenced");
    assert!(
        matches!(
            stale,
            SnapshotError::Manifest(aggbalancer_manifest::ManifestError::Fenced(_))
        ),
        "expected Fenced, got {stale:?}"
    );
    assert!(stale.is_fenced());
}

/// Wraps the in-memory store and records every range read.
#[derive(Clone)]
struct RecordingStore {
    inner: MemoryStore,
    ranges: Arc<Mutex<Vec<(String, u64, u64)>>>,
}

impl RecordingStore {
    fn new(inner: MemoryStore) -> Self {
        Self {
            inner,
            ranges: Arc::new(Mutex::new(Vec::new())),
        }
    }

    fn clear(&self) {
        self.ranges.lock().expect("range log").clear();
    }

    fn ranges(&self) -> Vec<(String, u64, u64)> {
        self.ranges.lock().expect("range log").clone()
    }
}

#[async_trait]
impl ObjectStore for RecordingStore {
    async fn get(&self, key: &str) -> StoreResult<Option<Object>> {
        self.inner.get(key).await
    }

    async fn get_range(&self, key: &str, start: u64, end: u64) -> StoreResult<Option<Vec<u8>>> {
        self.ranges
            .lock()
            .expect("range log")
            .push((key.to_owned(), start, end));
        self.inner.get_range(key, start, end).await
    }

    async fn put_if_absent(&self, key: &str, data: Vec<u8>) -> StoreResult<PutOutcome> {
        self.inner.put_if_absent(key, data).await
    }

    async fn put_if_match(&self, key: &str, data: Vec<u8>, etag: &str) -> StoreResult<PutOutcome> {
        self.inner.put_if_match(key, data, etag).await
    }

    async fn put(&self, key: &str, data: Vec<u8>) -> StoreResult<ObjectMeta> {
        self.inner.put(key, data).await
    }

    async fn list(&self, prefix: &str) -> StoreResult<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn delete(&self, key: &str) -> StoreResult<()> {
        self.inner.delete(key).await
    }
}

async fn upload_records(store: &MemoryStore, records: &[Record]) {
    let mut uploader = Uploader::new(store, NODE, INCARNATION, UploaderConfig::default());
    for chunk in records.chunks(5) {
        uploader
            .submit(chunk, AckMode::Fsync)
            .await
            .expect("submit");
        uploader.flush().await.expect("flush");
    }
}

fn clean_replay() -> Engine {
    let mut engine = Engine::new(test_plan());
    for record in sample_records() {
        apply_record(&mut engine, &record).expect("clean replay");
    }
    engine
}

#[tokio::test]
async fn recovery_with_snapshot_reads_only_blocks_after_covered_seq() {
    let store = MemoryStore::new();
    let manifests = ManifestStore::new(store.clone());
    let claimed = manifests
        .claim(SHARD, NODE, INCARNATION)
        .await
        .expect("claim");

    let records = sample_records();
    let mut engine = Engine::new(test_plan());
    for record in &records[..5] {
        apply_record(&mut engine, record).expect("apply pre-snapshot");
    }
    let snapshot = Snapshot::capture(
        SHARD,
        claimed.epoch,
        4,
        engine.watermark().unwrap_or_default(),
        &engine,
    );
    let writer = SnapshotStore::new(store.clone());
    let pointer = writer.publish(&snapshot, 0, 0).await.expect("publish");
    commit_snapshot(&manifests, SHARD, NODE, INCARNATION, claimed.epoch, pointer)
        .await
        .expect("commit");

    upload_records(&store, &records).await;

    let recording = RecordingStore::new(store.clone());
    let snapshots = SnapshotStore::new(recording.clone());
    let manifests = ManifestStore::new(recording.clone());
    recording.clear();

    let mut recovered = Engine::new(test_plan());
    let report = recover_into(
        &snapshots,
        &manifests,
        SHARD,
        &mut recovered,
        &RecoveryConfig::default().with_seal(10),
        apply_record,
    )
    .await
    .expect("recovery");

    assert!(report.snapshot_used);
    assert_eq!(report.snapshot_covered_seq, Some(4));
    assert_eq!(report.records_replayed, 5);
    assert_eq!(recovered.snapshot_state(), clean_replay().snapshot_state());
    assert_eq!(report.seal, Some(aggbalancer_manifest::SealOutcome::Sealed));
    assert!(
        store
            .get(&seal_key(
                &NodeId(NODE.to_owned()),
                Incarnation(INCARNATION),
                10
            ))
            .await
            .expect("seal marker")
            .is_some(),
        "recovery must seal the previous owner's WAL"
    );

    let ranges = recording.ranges();
    let old_key = object_key(NODE, INCARNATION, 0);
    let old_reader = WalObjectReader::open(&store, old_key.clone())
        .await
        .expect("open old object");
    for entry in old_reader
        .entries()
        .iter()
        .filter(|entry| entry.shard == SHARD)
    {
        assert!(
            !ranges
                .iter()
                .any(|(key, start, _)| key == &old_key && *start == entry.block_offset),
            "block at {} in {old_key} is before covered_seq and must not be read",
            entry.block_offset
        );
    }

    let new_key = object_key(NODE, INCARNATION, 5);
    let new_reader = WalObjectReader::open(&store, new_key.clone())
        .await
        .expect("open new object");
    for entry in new_reader
        .entries()
        .iter()
        .filter(|entry| entry.shard == SHARD)
    {
        assert!(
            ranges
                .iter()
                .any(|(key, start, _)| key == &new_key && *start == entry.block_offset),
            "block at {} in {new_key} is after covered_seq and must be read",
            entry.block_offset
        );
    }
}

#[tokio::test]
async fn recovery_without_snapshot_replays_from_start() {
    let store = MemoryStore::new();
    let manifests = ManifestStore::new(store.clone());
    manifests
        .claim(SHARD, NODE, INCARNATION)
        .await
        .expect("claim");
    upload_records(&store, &sample_records()).await;

    let snapshots = SnapshotStore::new(store.clone());
    let mut engine = Engine::new(test_plan());
    let report = recover_into(
        &snapshots,
        &manifests,
        SHARD,
        &mut engine,
        &RecoveryConfig::default(),
        apply_record,
    )
    .await
    .expect("recovery");

    assert!(!report.snapshot_used);
    assert_eq!(report.snapshot_covered_seq, None);
    assert_eq!(report.records_replayed, 10);
    assert_eq!(engine.snapshot_state(), clean_replay().snapshot_state());
}

#[tokio::test]
async fn recovery_reports_budget_exceeded() {
    let store = MemoryStore::new();
    let manifests = ManifestStore::new(store.clone());
    manifests
        .claim(SHARD, NODE, INCARNATION)
        .await
        .expect("claim");
    upload_records(&store, &sample_records()).await;

    let snapshots = SnapshotStore::new(store.clone());
    let records_error = recover(
        &snapshots,
        &manifests,
        SHARD,
        &RecoveryConfig::new(3, 64 * 1024 * 1024),
    )
    .await
    .expect_err("record budget");
    assert!(matches!(
        records_error,
        SnapshotError::BudgetExceeded {
            kind: aggbalancer_snapshot::BudgetKind::Records,
            ..
        }
    ));

    let bytes_error = recover(
        &snapshots,
        &manifests,
        SHARD,
        &RecoveryConfig::new(1_000, 1),
    )
    .await
    .expect_err("byte budget");
    assert!(matches!(
        bytes_error,
        SnapshotError::BudgetExceeded {
            kind: aggbalancer_snapshot::BudgetKind::Bytes,
            ..
        }
    ));
}

#[tokio::test]
async fn recover_corrupt_snapshot_is_a_typed_error() {
    let store = MemoryStore::new();
    let manifests = ManifestStore::new(store.clone());
    let claimed = manifests
        .claim(SHARD, NODE, INCARNATION)
        .await
        .expect("claim");

    let snapshot = capture_sample();
    let writer = SnapshotStore::new(store.clone());
    let key = writer.write_blob(&snapshot, 0).await.expect("write blob");
    let mut bytes = store.get(&key).await.expect("read").expect("exists").data;
    let stored = u32::from_le_bytes(bytes[44..48].try_into().expect("four bytes"));
    bytes[44..48].copy_from_slice(&(stored ^ 0xffff).to_le_bytes());
    store.put(&key, bytes).await.expect("corrupt blob");

    let pointer = SnapshotPointer {
        key,
        covered_seq: snapshot.covered_seq(),
        covered_offset: 0,
    };
    commit_snapshot(&manifests, SHARD, NODE, INCARNATION, claimed.epoch, pointer)
        .await
        .expect("commit");

    let snapshots = SnapshotStore::new(store.clone());
    let error = recover(&snapshots, &manifests, SHARD, &RecoveryConfig::default())
        .await
        .expect_err("corrupt snapshot");
    assert!(matches!(error, SnapshotError::ChecksumMismatch { .. }));
}

#[tokio::test]
async fn snapshot_store_is_idempotent_and_validates_pointer_shard() {
    let store = MemoryStore::new();
    let snapshots = SnapshotStore::new(store.clone());
    let snapshot = capture_sample();

    let key = snapshots.write_blob(&snapshot, 0).await.expect("write");
    assert_eq!(key, blob_key(SHARD, 9, 0));
    let again = snapshots
        .write_blob(&snapshot, 0)
        .await
        .expect("identical write is idempotent");
    assert_eq!(again, key);

    let loaded = snapshots.read_blob(&key).await.expect("read");
    assert_eq!(loaded, snapshot);

    let pointer = snapshots.publish(&snapshot, 1, 123).await.expect("publish");
    assert_eq!(pointer.covered_seq, snapshot.covered_seq());
    assert_eq!(pointer.covered_offset, 123);
    assert_eq!(
        snapshots.read_pointer(SHARD, &pointer).await.expect("read"),
        snapshot
    );

    let wrong_shard = snapshots
        .read_pointer(SHARD + 1, &pointer)
        .await
        .expect_err("wrong shard");
    assert!(matches!(wrong_shard, SnapshotError::ShardMismatch { .. }));

    let bad_pointer = SnapshotPointer {
        key: pointer.key.clone(),
        covered_seq: pointer.covered_seq + 1,
        covered_offset: pointer.covered_offset,
    };
    let mismatch = snapshots
        .read_pointer(SHARD, &bad_pointer)
        .await
        .expect_err("pointer mismatch");
    assert!(matches!(mismatch, SnapshotError::PointerMismatch { .. }));
}
