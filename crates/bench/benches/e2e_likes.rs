//! End-to-end like/unlike workload on a single-node shard manager.
//!
//! This is deliberately the smallest useful version of the product path: a
//! real `ShardManager` owns four shards on one node, a tumbling plan aggregates
//! `likes` and `unlikes` per user, and every append goes through the shard's WAL,
//! uploader and plan engine. The object store is in-memory.
//!
//! Setup preloads a realistic population: 512 users, four five-minute windows
//! and four events per user per window (8,192 events), using a mix of likes and
//! unlikes. It then advances the watermark so those windows are closed and their
//! result objects exist.
//!
//! The benchmark measures:
//!
//! * `ingest`: append throughput for mixed like/unlike batches (`events/s`);
//! * `query_window`: `ShardManager::query` over the preloaded closed windows;
//! * `query_user`: the same shard query on one window, reduced to one user.
//!
//! The query API has no group filter, so `query_user` includes the scan of that
//! window and a client-side row selection. It is a latency proxy for the
//! per-user path, not a separate server-side index.
//!
//! Run with:
//!
//! ```sh
//! CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-criterion \
//!   cargo bench -p aggbalancer-bench --bench e2e_likes
//! ```
//!
//! Set `AGG_BENCH_TMPDIR` to place the manager's local WAL on a real filesystem.

use std::env;
use std::fs;
use std::hint::black_box;
use std::sync::Arc;

use aggbalancer_core::{
    AckMode, Incarnation, Member, MemberState, NodeId, RingDocument, StreamName, SystemClock,
    TenantId,
};
use aggbalancer_ingest::IngestEvent;
use aggbalancer_objstore::MemoryStore;
use aggbalancer_plan::{AggregateSpec, CompiledPlan, Expr, GroupKey, Plan, Value};
use aggbalancer_shard::{ShardManager, ShardManagerConfig};
use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use tempfile::TempDir;
use tokio::runtime::Runtime;

const SHARDS: u32 = 4;
const NODE: &str = "n1";
const INCARNATION: u64 = 1;
const VIEW: &str = "likes_by_user";
const USERS: u64 = 512;
const WINDOW_MS: i64 = 300_000;
const BASE_MS: i64 = 1_700_000_100_000;
const PRELOAD_WINDOWS: usize = 4;
const EVENTS_PER_WINDOW: usize = 2_048;
const PRELOAD_BATCH: usize = 128;
const INGEST_BATCH: usize = 128;

struct Fixture {
    manager: ShardManager<MemoryStore>,
    window_from: i64,
    window_to: i64,
    user_from: i64,
    user_to: i64,
    target_user: i64,
    // Kept alive so the manager's local WAL directory exists for the run.
    _dir: TempDir,
}

fn bench_temp_dir() -> std::io::Result<TempDir> {
    match env::var_os("AGG_BENCH_TMPDIR") {
        Some(path) => {
            fs::create_dir_all(&path)?;
            TempDir::new_in(path)
        }
        None => TempDir::new(),
    }
}

fn likes_plan() -> CompiledPlan {
    let likes = Expr::case(
        vec![(
            Expr::eq(Expr::column("delta"), Expr::lit(Value::Int(1))),
            Expr::lit(Value::Int(1)),
        )],
        Expr::lit(Value::Int(0)),
    );
    let unlikes = Expr::case(
        vec![(
            Expr::eq(Expr::column("delta"), Expr::lit(Value::Int(-1))),
            Expr::lit(Value::Int(1)),
        )],
        Expr::lit(Value::Int(0)),
    );

    Plan::builder("likes")
        .tumbling(WINDOW_MS)
        .aggregate(
            vec![GroupKey::new("user_id", Expr::column("user_id"))],
            vec![
                AggregateSpec::sum("likes", likes),
                AggregateSpec::sum("unlikes", unlikes),
                AggregateSpec::count_all("events"),
            ],
        )
        .sink(VIEW)
        .compile()
        .expect("valid like/unlike plan")
}

fn ring() -> RingDocument {
    let mut ring = RingDocument::new(SHARDS);
    ring.members = vec![Member {
        id: NodeId(NODE.to_owned()),
        address: String::new(),
        weight: 1.0,
        state: MemberState::Active,
        incarnation: Incarnation(INCARNATION),
    }];
    ring
}

fn mix(mut value: u64) -> u64 {
    value ^= value >> 30;
    value = value.wrapping_mul(0xBF58_476D_1CE4_E5B9);
    value ^= value >> 27;
    value = value.wrapping_mul(0x94D0_49BB_1331_11EB);
    value ^ (value >> 31)
}

fn make_event(index: u64, time_ms: i64) -> IngestEvent {
    let user_id = (mix(index) % USERS) as i64;
    let post_id = (mix(index.wrapping_add(1)) % 10_000) as i64;
    // Roughly one in nine events is an unlike.
    let delta = if mix(index.wrapping_add(2)).is_multiple_of(9) {
        -1
    } else {
        1
    };
    let payload = format!(r#"{{"user_id":{user_id},"post_id":{post_id},"delta":{delta}}}"#);
    IngestEvent::new(time_ms, None, payload.into_bytes())
}

fn make_batch(first_index: u64, first_time: i64, len: usize) -> Vec<IngestEvent> {
    (0..len)
        .map(|offset| make_event(first_index + offset as u64, first_time + offset as i64))
        .collect()
}

fn append(
    runtime: &Runtime,
    manager: &ShardManager<MemoryStore>,
    shard: u32,
    events: &[IngestEvent],
    ack: AckMode,
) {
    let tenant = TenantId("bench".to_owned());
    let stream = StreamName("likes".to_owned());
    let result = runtime
        .block_on(manager.append(&tenant, &stream, shard, events, ack))
        .expect("shard append");
    assert_eq!(result.accepted as usize, events.len());
}

fn preload(runtime: &Runtime, manager: &ShardManager<MemoryStore>) {
    for window in 0..PRELOAD_WINDOWS {
        for shard in 0..SHARDS {
            let mut batch = Vec::with_capacity(PRELOAD_BATCH);
            for offset in (shard as usize..EVENTS_PER_WINDOW).step_by(SHARDS as usize) {
                let index = window as u64 * EVENTS_PER_WINDOW as u64 + offset as u64;
                let time = BASE_MS
                    + window as i64 * WINDOW_MS
                    + (offset as i64 + 1) * WINDOW_MS / (EVENTS_PER_WINDOW as i64 + 1);
                batch.push(make_event(index, time));
                if batch.len() == PRELOAD_BATCH {
                    append(runtime, manager, shard, &batch, AckMode::Fsync);
                    batch.clear();
                }
            }
            if !batch.is_empty() {
                append(runtime, manager, shard, &batch, AckMode::Fsync);
            }
        }
    }

    // Move every shard's watermark past the last preload window so its result
    // objects are written and the query benchmarks read closed windows.
    let close_time = BASE_MS + PRELOAD_WINDOWS as i64 * WINDOW_MS + 1;
    for shard in 0..SHARDS {
        let event = make_event(u64::MAX / 2, close_time);
        append(runtime, manager, shard, &[event], AckMode::Fsync);
    }
}

fn setup(runtime: &Runtime) -> Fixture {
    let dir = bench_temp_dir().expect("temporary directory");
    let store = MemoryStore::new();
    let config = ShardManagerConfig::new(dir.path());
    let manager = ShardManager::from_compiled_plan(
        store,
        Arc::new(SystemClock),
        NODE,
        INCARNATION,
        likes_plan(),
        config,
    )
    .expect("shard manager");
    runtime
        .block_on(manager.apply_ring(&ring()))
        .expect("apply ring");
    preload(runtime, &manager);

    let window_from = BASE_MS;
    let window_to = BASE_MS + PRELOAD_WINDOWS as i64 * WINDOW_MS;
    let rows = runtime
        .block_on(manager.query(VIEW, 0, window_from, window_to))
        .expect("closed-window query must succeed");
    assert!(!rows.is_empty(), "preload must close windows with rows");

    let target_user = match rows[0].group.first() {
        Some(Value::Int(user)) => *user,
        other => panic!("expected an integer user group, got {other:?}"),
    };

    let user_from = BASE_MS + 2 * WINDOW_MS;
    let user_to = user_from + WINDOW_MS;
    let user_rows = runtime
        .block_on(manager.query(VIEW, 0, user_from, user_to))
        .expect("per-user window query must succeed");
    assert!(
        user_rows
            .iter()
            .any(|row| { row.group.first() == Some(&Value::Int(target_user)) }),
        "target user must appear in the selected per-user window"
    );

    Fixture {
        manager,
        window_from,
        window_to,
        user_from,
        user_to,
        target_user,
        _dir: dir,
    }
}

fn bench_ingest(
    group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
    runtime: &Runtime,
    fixture: &Fixture,
) {
    group.throughput(Throughput::Elements(INGEST_BATCH as u64));

    let mut next_index = (PRELOAD_WINDOWS * EVENTS_PER_WINDOW) as u64 + 1_000_000;
    let mut next_time = BASE_MS + (PRELOAD_WINDOWS as i64 + 1) * WINDOW_MS + 1;
    let mut next_shard = 0u32;

    group.bench_function(BenchmarkId::new("ingest", "mixed-like-unlike"), |bencher| {
        bencher.iter_batched(
            || {
                let batch = make_batch(next_index, next_time, INGEST_BATCH);
                next_index += INGEST_BATCH as u64;
                next_time += INGEST_BATCH as i64;
                let shard = next_shard % SHARDS;
                next_shard = next_shard.wrapping_add(1);
                (shard, batch)
            },
            |(shard, batch)| {
                let tenant = TenantId("bench".to_owned());
                let stream = StreamName("likes".to_owned());
                let ack = runtime
                    .block_on(fixture.manager.append(
                        &tenant,
                        &stream,
                        shard,
                        &batch,
                        AckMode::Fsync,
                    ))
                    .expect("ingest append");
                black_box(ack);
            },
            BatchSize::SmallInput,
        );
    });
}

fn bench_queries(
    group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
    runtime: &Runtime,
    fixture: &Fixture,
) {
    group.bench_function(BenchmarkId::new("query_window", "closed"), |bencher| {
        bencher.iter(|| {
            let rows = runtime
                .block_on(
                    fixture
                        .manager
                        .query(VIEW, 0, fixture.window_from, fixture.window_to),
                )
                .expect("window query");
            black_box(rows);
        });
    });

    group.bench_function(BenchmarkId::new("query_user", "one-window"), |bencher| {
        bencher.iter(|| {
            let rows = runtime
                .block_on(
                    fixture
                        .manager
                        .query(VIEW, 0, fixture.user_from, fixture.user_to),
                )
                .expect("user query");
            let found = rows
                .into_iter()
                .find(|row| row.group.first() == Some(&Value::Int(fixture.target_user)));
            black_box(found);
        });
    });
}

fn bench_e2e_likes(c: &mut Criterion) {
    let runtime = Runtime::new().expect("tokio runtime");
    let fixture = setup(&runtime);

    let mut group = c.benchmark_group("e2e_likes");

    bench_ingest(&mut group, &runtime, &fixture);
    bench_queries(&mut group, &runtime, &fixture);

    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default().configure_from_args();
    targets = bench_e2e_likes
}
criterion_main!(benches);
