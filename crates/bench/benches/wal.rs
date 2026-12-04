//! WAL append cost: group commit with fsync versus upload acknowledgement.
//!
//! For batch sizes 1, 32 and 256 this measures one `LocalWal::append` under
//! `AckMode::Fsync` (one `sync_data` per batch) and one `Uploader::submit` under
//! `AckMode::Upload` (buffer, encode an object and `put_if_absent` it before the
//! call returns).
//!
//! Each case is registered twice:
//!
//! * `records/<batch>` with `Throughput::Elements(batch)` -> records/s;
//! * `bytes/<batch>` with `Throughput::Bytes(frame bytes per batch)` -> MB/s.
//!
//! Setup is excluded from the timed routine with `iter_batched`: every iteration
//! gets a fresh `LocalWal` or a fresh in-memory store/uploader, so one case does
//! not turn into a test of a growing file or object store. The payload is fixed
//! per case and built before the timed loop.
//!
//! Run with:
//!
//! ```sh
//! CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-criterion \
//!   cargo bench -p aggbalancer-bench --bench wal
//! ```
//!
//! Set `AGG_BENCH_TMPDIR` to place local WAL files on a real filesystem; if it
//! is unset `tempfile` uses the process temporary directory.

use std::env;
use std::fs;
use std::hint::black_box;

use aggbalancer_core::AckMode;
use aggbalancer_objstore::MemoryStore;
use aggbalancer_wal::{
    FRAME_PREFIX_LEN, LocalWal, Record, Uploader, UploaderConfig, WalConfig, encoded_len,
};
use criterion::{BatchSize, BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use tempfile::TempDir;
use tokio::runtime::Runtime;

const PAYLOAD_BYTES: usize = 96;
const BATCHES: [usize; 3] = [1, 32, 256];

#[derive(Clone, Copy)]
enum Metric {
    Records,
    Bytes,
}

fn build_batch(len: usize) -> Vec<Record> {
    (0..len)
        .map(|index| {
            Record::new(
                (index % 64) as u32,
                1_700_000_000_000 + index as i64,
                deterministic_payload(index as u64, PAYLOAD_BYTES),
            )
            .with_seq(index as u64 + 1)
        })
        .collect()
}

/// Encoded WAL bytes for one batch, including the per-record frame prefix.
fn batch_bytes(batch: &[Record]) -> u64 {
    batch.iter().fold(0u64, |total, record| {
        let body = encoded_len(record).expect("valid benchmark record") as u64;
        total.saturating_add(FRAME_PREFIX_LEN + body)
    })
}

fn deterministic_payload(index: u64, len: usize) -> Vec<u8> {
    let mut state = index
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(0xD1B5_4A32_D192_ED03);
    let mut payload = vec![0u8; len];
    for byte in &mut payload {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        *byte = (state >> 33) as u8;
    }
    payload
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

fn set_throughput(
    group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
    metric: Metric,
    batch: &[Record],
) {
    match metric {
        Metric::Records => {
            group.throughput(Throughput::Elements(black_box(batch.len() as u64)));
        }
        Metric::Bytes => {
            group.throughput(Throughput::Bytes(black_box(batch_bytes(batch))));
        }
    }
}

fn bench_fsync(
    group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
    len: usize,
    batch: &[Record],
    metric: Metric,
) {
    let name = match metric {
        Metric::Records => "fsync_records",
        Metric::Bytes => "fsync_bytes",
    };
    set_throughput(group, metric, batch);
    group.bench_with_input(BenchmarkId::new(name, len), batch, |bencher, batch| {
        bencher.iter_batched(
            || {
                let dir = bench_temp_dir().expect("temporary directory");
                let wal = LocalWal::open(dir.path(), 1u64, WalConfig::default())
                    .expect("open benchmark WAL");
                (dir, wal)
            },
            |(_dir, mut wal)| {
                let outcome = wal
                    .append(black_box(batch), AckMode::Fsync)
                    .expect("fsync append");
                black_box(outcome);
            },
            BatchSize::SmallInput,
        );
    });
}

fn bench_upload(
    group: &mut criterion::BenchmarkGroup<'_, criterion::measurement::WallTime>,
    runtime: &Runtime,
    len: usize,
    batch: &[Record],
    metric: Metric,
) {
    let name = match metric {
        Metric::Records => "upload_records",
        Metric::Bytes => "upload_bytes",
    };
    let config = UploaderConfig::new()
        .with_target_block_bytes(64 * 1024)
        .with_max_object_bytes(4 * 1024 * 1024);

    set_throughput(group, metric, batch);
    group.bench_with_input(BenchmarkId::new(name, len), batch, |bencher, batch| {
        bencher.iter_batched(
            || {
                let store = MemoryStore::new();
                let uploader = Uploader::new(&store, "n1", 1u64, config.clone());
                (store, uploader)
            },
            |(_store, mut uploader)| {
                let outcome = runtime
                    .block_on(uploader.submit(black_box(batch), AckMode::Upload))
                    .expect("upload-ack submit");
                black_box(outcome);
            },
            BatchSize::SmallInput,
        );
    });
}

fn bench_wal(c: &mut Criterion) {
    let runtime = Runtime::new().expect("tokio runtime");
    let mut group = c.benchmark_group("wal");

    for len in BATCHES {
        let batch = build_batch(len);
        for metric in [Metric::Records, Metric::Bytes] {
            bench_fsync(&mut group, len, &batch, metric);
            bench_upload(&mut group, &runtime, len, &batch, metric);
        }
    }

    group.finish();
}

criterion_group! {
    name = benches;
    config = Criterion::default().configure_from_args();
    targets = bench_wal
}
criterion_main!(benches);
