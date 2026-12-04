//! Recovery: snapshot load plus WAL tail replay.
//!
//! Each fixture commits a snapshot covering 90% of a 100k/500k/1M-record log
//! and uploads the remaining 10% (10k/50k/100k records) as real WAL objects to
//! an in-memory object store. Before timing, the fixture performs one recovery
//! and asserts that its engine state is byte-for-byte equal to a clean replay of
//! every record.
//!
//! Each case is registered twice:
//!
//! * `records/<replayed>` with `Throughput::Elements(replayed records)` -> records/s;
//! * `bytes/<replayed>` with `Throughput::Bytes(log object bytes)` -> bytes/s.
//!
//! All world setup (compiling the plan, building the snapshot, uploading the
//! tail, and the correctness check) happens before Criterion starts. The only
//! per-iteration work is creating an empty engine in `iter_batched` setup and
//! running `recover_into`.
//!
//! Run with:
//!
//! ```sh
//! CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-criterion \
//!   cargo bench -p aggbalancer-bench --bench recovery
//! ```

use std::hint::black_box;

use aggbalancer_core::{AckMode, ObjectStore};
use aggbalancer_objstore::MemoryStore;
use aggbalancer_plan::{
    AggregateSpec, CompiledPlan, Engine, Event, Expr, GroupKey, Plan, Row, Value,
};
use aggbalancer_snapshot::{
    ManifestStore, RecoveryConfig, Snapshot, SnapshotStore, commit_snapshot, recover_into,
};
use aggbalancer_wal::{Record, Uploader, UploaderConfig};
use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use tokio::runtime::Runtime;

const SHARD: u32 = 0;
const NODE: &str = "n1";
const INCARNATION: u64 = 1;
const GROUPS: u64 = 256;
const WINDOW_MS: i64 = 60_000;
const BASE_MS: i64 = 1_700_000_000_000;
const PAYLOAD_LEN: usize = 20;
/// Tail sizes replayed after the 90% snapshot; logs are 10x these sizes.
const REPLAY_RECORDS: [usize; 3] = [10_000, 50_000, 100_000];

#[derive(Clone, Copy)]
enum Metric {
    Records,
    Bytes,
}

struct Fixture {
    plan: CompiledPlan,
    snapshots: SnapshotStore<MemoryStore>,
    manifests: ManifestStore<MemoryStore>,
    tail_count: u64,
    log_bytes: u64,
}

fn recovery_plan() -> CompiledPlan {
    Plan::builder("events")
        .tumbling(WINDOW_MS)
        .aggregate(
            vec![GroupKey::new("bucket", Expr::column("bucket"))],
            vec![
                AggregateSpec::count_all("events"),
                AggregateSpec::sum("value", Expr::column("value")),
            ],
        )
        .sink("bench_recovery")
        .compile()
        .expect("valid recovery plan")
}

fn push_event(engine: &mut Engine, index: u64) {
    let mut row = Row::new();
    row.insert("bucket".to_owned(), Value::Int((index % GROUPS) as i64));
    row.insert("value".to_owned(), Value::Int((index % 7) as i64));
    engine
        .push(Event::new(recovery_time(index), row))
        .expect("benchmark event");
}

fn recovery_time(index: u64) -> i64 {
    BASE_MS + (index % WINDOW_MS as u64) as i64
}

fn recovery_payload(index: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(PAYLOAD_LEN);
    out.extend_from_slice(&recovery_time(index).to_le_bytes());
    out.extend_from_slice(&((index % GROUPS) as u32).to_le_bytes());
    out.extend_from_slice(&((index % 7) as i64).to_le_bytes());
    debug_assert_eq!(out.len(), PAYLOAD_LEN);
    out
}

fn apply_record(
    engine: &mut Engine,
    record: &Record,
) -> Result<(), aggbalancer_snapshot::SnapshotError> {
    let bytes = record.payload.as_slice();
    if bytes.len() != PAYLOAD_LEN {
        return Err(aggbalancer_snapshot::SnapshotError::Replay(format!(
            "record {} has {} payload bytes, expected {PAYLOAD_LEN}",
            record.seq,
            bytes.len()
        )));
    }
    let time = i64::from_le_bytes(bytes[0..8].try_into().expect("fixed slice"));
    let bucket = u32::from_le_bytes(bytes[8..12].try_into().expect("fixed slice"));
    let value = i64::from_le_bytes(bytes[12..20].try_into().expect("fixed slice"));

    let mut row = Row::new();
    row.insert("bucket".to_owned(), Value::Int(i64::from(bucket)));
    row.insert("value".to_owned(), Value::Int(value));
    engine
        .push(Event::new(time, row))
        .map(|_| ())
        .map_err(|error| aggbalancer_snapshot::SnapshotError::Replay(error.to_string()))
}

fn prepare(runtime: &Runtime, replay_records: usize) -> Fixture {
    // The snapshot covers 90% of the log; the remaining 10% is the tail.
    let log_records = replay_records * 10;
    let covered = log_records - replay_records;
    let plan = recovery_plan();
    let store = MemoryStore::new();
    let manifests = ManifestStore::new(store.clone());
    let snapshots = SnapshotStore::new(store.clone());

    let fixture = runtime.block_on(async {
        let claimed = manifests
            .claim(SHARD, NODE, INCARNATION)
            .await
            .expect("claim shard");

        let mut snapshot_engine = Engine::new(plan.clone());
        for index in 0..covered as u64 {
            push_event(&mut snapshot_engine, index);
        }
        let snapshot = Snapshot::capture(
            SHARD,
            claimed.epoch,
            covered as u64,
            snapshot_engine.watermark().unwrap_or_default(),
            &snapshot_engine,
        );
        let pointer = snapshots
            .publish(&snapshot, 0, 0)
            .await
            .expect("publish snapshot");
        commit_snapshot(&manifests, SHARD, NODE, INCARNATION, claimed.epoch, pointer)
            .await
            .expect("commit snapshot");

        let tail: Vec<Record> = (covered..log_records)
            .map(|index| Record {
                shard: SHARD,
                seq: index as u64 + 1,
                event_time_ms: recovery_time(index as u64),
                event_id: None,
                payload: recovery_payload(index as u64),
            })
            .collect();

        let mut uploader = Uploader::new(
            &store,
            NODE,
            INCARNATION,
            UploaderConfig::new()
                .with_target_block_bytes(64 * 1024)
                .with_max_object_bytes(4 * 1024 * 1024),
        );
        for chunk in tail.chunks(1_024) {
            uploader
                .submit(chunk, AckMode::Fsync)
                .await
                .expect("queue WAL tail");
            uploader.flush().await.expect("upload WAL tail");
        }

        let log_bytes = store
            .list("wal/")
            .await
            .expect("list WAL objects")
            .into_iter()
            .map(|object| object.size)
            .fold(0u64, u64::saturating_add);

        // Correctness check once, before timing: snapshot + tail replay must
        // produce exactly the same canonical state as replaying every record.
        let mut recovered = Engine::new(plan.clone());
        let report = recover_into(
            &snapshots,
            &manifests,
            SHARD,
            &mut recovered,
            &RecoveryConfig::default(),
            apply_record,
        )
        .await
        .expect("setup recovery");
        assert!(report.snapshot_used, "recovery must use the snapshot");
        assert_eq!(report.records_replayed as usize, log_records - covered);

        let mut clean = Engine::new(plan.clone());
        for index in 0..log_records as u64 {
            push_event(&mut clean, index);
        }
        assert_eq!(
            recovered.snapshot_state(),
            clean.snapshot_state(),
            "recovered state must equal a clean replay at {log_records} records"
        );

        Fixture {
            plan,
            snapshots,
            manifests,
            tail_count: report.records_replayed,
            log_bytes,
        }
    });

    fixture
}

fn bench_case(
    group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
    runtime: &Runtime,
    replay_records: usize,
    fixture: &Fixture,
    metric: Metric,
) {
    let (name, throughput) = match metric {
        Metric::Records => (
            "records",
            Throughput::Elements(black_box(fixture.tail_count)),
        ),
        Metric::Bytes => ("bytes", Throughput::Bytes(black_box(fixture.log_bytes))),
    };
    group.throughput(throughput);
    group.bench_with_input(
        BenchmarkId::new(name, replay_records),
        fixture,
        |bencher, fixture| {
            bencher.iter_batched(
                || Engine::new(fixture.plan.clone()),
                |mut engine| {
                    let report = runtime
                        .block_on(recover_into(
                            &fixture.snapshots,
                            &fixture.manifests,
                            SHARD,
                            &mut engine,
                            &RecoveryConfig::default(),
                            apply_record,
                        ))
                        .expect("recovery");
                    black_box((report, engine));
                },
                BatchSize::SmallInput,
            );
        },
    );
}

fn bench_recovery(c: &mut Criterion) {
    let runtime = Runtime::new().expect("tokio runtime");
    let mut group = c.benchmark_group("recovery");

    for replay_records in REPLAY_RECORDS {
        let fixture = prepare(&runtime, replay_records);
        for metric in [Metric::Records, Metric::Bytes] {
            bench_case(&mut group, &runtime, replay_records, &fixture, metric);
        }
    }

    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default().configure_from_args();
    targets = bench_recovery
}
criterion_main!(benches);
