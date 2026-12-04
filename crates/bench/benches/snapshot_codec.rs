//! Snapshot container codec: zstd encode and decode of 1k and 10k groups.
//!
//! The engine state is built once per group count. Encoding measures
//! `Snapshot::encode` (canonical state + zstd); decoding measures
//! `Snapshot::decode` (validate header, decompress, verify CRC) from a blob
//! prepared before the timed loop.
//!
//! Run with:
//!
//! ```sh
//! CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-criterion \
//!   cargo bench -p aggbalancer-bench --bench snapshot_codec
//! ```

use std::hint::black_box;

use aggbalancer_plan::{AggregateSpec, Engine, Event, Expr, GroupKey, Plan, Row, Value};
use aggbalancer_snapshot::Snapshot;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};

const SHARD: u32 = 0;
const EPOCH: u64 = 1;
const BASE_MS: i64 = 1_700_000_000_000;
const WINDOW_MS: i64 = 60_000;
const GROUPS: [u64; 2] = [1_000, 10_000];

fn plan() -> aggbalancer_plan::CompiledPlan {
    Plan::builder("events")
        .tumbling(WINDOW_MS)
        .aggregate(
            vec![GroupKey::new("group_id", Expr::column("group_id"))],
            vec![AggregateSpec::sum("value", Expr::column("value"))],
        )
        .sink("bench_snapshot")
        .compile()
        .expect("valid snapshot plan")
}

fn snapshot(groups: u64) -> Snapshot {
    let mut engine = Engine::new(plan());
    for index in 0..groups {
        let mut row = Row::new();
        row.insert("group_id".to_owned(), Value::Int(index as i64));
        row.insert("value".to_owned(), Value::Int((index % 7) as i64));
        engine
            .push(Event::new(BASE_MS, row))
            .expect("benchmark event");
    }
    Snapshot::capture(
        SHARD,
        EPOCH,
        groups,
        engine.watermark().unwrap_or_default(),
        &engine,
    )
}

fn bench_snapshot_codec(c: &mut Criterion) {
    let mut group = c.benchmark_group("snapshot_codec");

    for groups in GROUPS {
        let snapshot = snapshot(groups);
        let encoded = snapshot.encode().expect("encode snapshot");
        group.throughput(Throughput::Elements(groups));

        group.bench_with_input(
            BenchmarkId::new("encode", groups),
            &snapshot,
            |bencher, snapshot| {
                bencher.iter(|| black_box(snapshot.encode().expect("encode snapshot")));
            },
        );
        group.bench_with_input(
            BenchmarkId::new("decode", groups),
            &encoded,
            |bencher, encoded| {
                bencher.iter(|| {
                    black_box(Snapshot::decode(black_box(encoded)).expect("decode snapshot"))
                });
            },
        );
    }

    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default().configure_from_args();
    targets = bench_snapshot_codec
}
criterion_main!(benches);
