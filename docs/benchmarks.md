# Benchmarks

This page records the v0 benchmark scaffolding and the first local baselines
for issue #20. There are **no performance targets yet**: the numbers below are
observations, not SLAs. Targets come later, after the workloads and the
hardware they run on are agreed.

The harness lives in `crates/bench` (`aggbalancer-bench`). It is deterministic
and uses the real placement, WAL, snapshot and object-store crates. It also has
a tiny `--smoke` mode that CI can run on every change.

## Running

Smoke run (fast; used by `cargo test -p aggbalancer-bench` too):

```sh
CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-metrics \
  cargo run -p aggbalancer-bench -- --smoke
```

Full baseline run (release profile, WAL data on a real filesystem rather than
`/tmp` if `/tmp` is a tmpfs):

```sh
mkdir -p /root/.cache/aggbalancer/bench-tmp
AGG_BENCH_TMPDIR=/root/.cache/aggbalancer/bench-tmp \
CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-metrics \
  cargo run --release -p aggbalancer-bench
```

Set `AGG_BENCH_TMPDIR` to choose where the WAL-throughput workload creates its
temporary directory. If unset, `tempfile` uses the process temporary directory.
The recovery workload always uses `MemoryStore` and creates no files.

The tests:

```sh
CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-metrics cargo test -p aggbalancer-metrics
CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-metrics cargo test -p aggbalancer-bench
```

## Report format

Every measurement is one line with a stable shape:

```text
bench name=<placement|wal|recovery> iterations=<n> ... elapsed_ms=<f64> ... <derived>=<f64>
```

Fields do not contain spaces, so a line can be parsed by splitting on
whitespace and then on `=`.

- `placement`: `shards`, `nodes`, `iterations` (timed recomputes), `elapsed_ms`,
  `recomputes_per_sec`, `assignments_per_sec`, `hashes_per_sec`. A "hash" is one
  weighted-rendezvous candidate score.
- `wal`: `records`, `batch_records`, `fsyncs`, `bytes` (encoded WAL bytes,
  including frame overhead), `elapsed_ms`, `records_per_sec`, `mb_per_sec`
  (decimal MB/s), `batches_per_sec`. One batch is one group commit and one
  fsync.
- `recovery`: `log_records`, `snapshot_records`, `replayed_records`,
  `snapshot_used`, `snapshot_bytes` (compressed blob), `log_bytes` (uploaded WAL
  objects), `elapsed_ms`, `records_per_sec`, `mb_per_sec` (log bytes per second).
  Recovery rows are emitted for each configured log size.

The full mode uses 4096 shards x 100 nodes, 100,000 WAL records in 256-record
batches, and recovery logs of 10k, 50k and 100k records. The snapshot covers the
first 10% of each recovery log; the rest is replayed. Recovery uses a small
256-group tumbling-window plan, so the snapshot is intentionally small.

## Local baseline

Measured once on 2026-12-04. This is a shared QEMU VM, not a benchmark lab, so
expect a different machine to produce different numbers.

| Item | Value |
|------|-------|
| Kernel | Linux 6.12.74+deb13+1-amd64, x86_64 |
| CPU | 2 vCPU, QEMU Virtual CPU version 2.5+ |
| Memory | 1.9 GiB RAM |
| Rust | `rustc`/`cargo` 1.100.1, stable, edition 2024 |
| Profile | workspace `release` (`lto = "thin"`, `codegen-units = 1`) |
| WAL temp filesystem | ext-family filesystem on `/dev/vda4` |
| Object store | `MemoryStore` for recovery |
| Concurrency | single process, no CPU pinning, one run |

### Headline numbers

1. **Placement:** a full 4096-shard x 100-node recompute took **about 100 ms**
   (468 ms for 5 recomputes, **10.7 recomputes/s**, **4.37M candidate
   scores/s**).
2. **WAL append:** **149,482 records/s** and **19.1 MB/s** of encoded WAL bytes
   with one fsync per 256-record group commit (100,000 records in 669 ms, 391
   fsyncs).
3. **Recovery:** replaying 90,000 records after a snapshot took **97.9 ms**
   (**919,541 records/s**) from a 100,000-record log, with a compressed
   snapshot of 779 bytes and 490,968 bytes of uploaded WAL objects.

### Placement

| Iterations | Shards | Nodes | Elapsed (ms) | Recomputes/s | Candidate scores/s |
|-----------:|-------:|------:|-------------:|-------------:|-------------------:|
| 5 | 4096 | 100 | 468.420 | 10.674 | 4,372,148.838 |

### WAL append with group commit

| Records | Batch | Fsyncs | Encoded bytes | Elapsed (ms) | Records/s | MB/s |
|--------:|------:|-------:|--------------:|-------------:|----------:|-----:|
| 100,000 | 256 | 391 | 12,800,000 | 668.978 | 149,481.761 | 19.134 |

### Recovery against log size

Snapshot covers 10% of the log; `elapsed_ms` starts immediately before
`recover_into` and includes loading the snapshot and range-reading/replaying the
tail. The matching "clean replay" state check runs after the timer stops.

| Log records | Snapshot records | Replayed | Snapshot bytes | WAL bytes | Elapsed (ms) | Replay records/s |
|------------:|-----------------:|---------:|---------------:|----------:|-------------:|-----------------:|
| 10,000 | 1,000 | 9,000 | 777 | 49,686 | 12.540 | 717,709.416 |
| 50,000 | 5,000 | 45,000 | 790 | 247,879 | 71.057 | 633,294.362 |
| 100,000 | 10,000 | 90,000 | 779 | 490,968 | 97.875 | 919,540.916 |

The WAL byte counts are small because the benchmark payload is deterministic
and highly compressible (time cycling inside one window, a small group set and a
small value set). The purpose of this workload is recovery scaling and object
count, not compression ratio.

## Notes and limitations

- These are single-run numbers with no warm-up repetitions and no statistics.
  They are baselines for regression tracking, not measurements with confidence
  intervals.
- `--smoke` uses deliberately tiny sizes (64 shards, 8 nodes, 512 WAL records,
  one 512-record recovery). Its numbers are not meaningful for capacity
  planning; it exists to keep the code path exercised in CI.
- Recovery runs against `MemoryStore`, so it excludes network and real object
  store latency. The WAL workload does perform real fsyncs on the temporary
  filesystem.
- The placement workload intentionally uses the public `RendezvousPlacement`
  API, including its per-assignment rule compilation, because that is the path
  the product uses.
- Targets remain future work.

## Criterion bench suite (issue #25)

`crates/bench/benches` adds five Criterion targets on top of the original
deterministic harness. They use the real placement, WAL, snapshot, plan and shard
crates, and they need no network at run time. Criterion writes its reports under
`target/criterion` (or the `CARGO_TARGET_DIR` in use).

Prerequisites and compile check:

```sh
CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-criterion \
  cargo test -p aggbalancer-bench
CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-criterion \
  cargo bench -p aggbalancer-bench --no-run
```

Run one target at a time:

```sh
CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-criterion \
  cargo bench -p aggbalancer-bench --bench placement
CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-criterion \
  cargo bench -p aggbalancer-bench --bench wal
CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-criterion \
  cargo bench -p aggbalancer-bench --bench recovery
CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-criterion \
  cargo bench -p aggbalancer-bench --bench e2e_likes
CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-criterion \
  cargo bench -p aggbalancer-bench --bench snapshot_codec
```

Any Criterion flag can be appended after `--`; the targets call
`Criterion::configure_from_args()`, so flags are not overridden by the harness.
Defaults are Criterion's own (100 samples, 3 s warm-up, 5 s measurement). A fast
local loop (smaller statistical sample, no plots) is:

```sh
CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-criterion \
  cargo bench -p aggbalancer-bench --bench placement -- \
    --sample-size 10 --measurement-time 1 --warm-up-time 0.2 --noplot
```

Set `AGG_BENCH_TMPDIR` to put the WAL and shard-manager local files on a real
filesystem instead of the process temporary directory.

### What each target measures

| Target | Workload | Criterion throughput |
|--------|----------|----------------------|
| `placement` | One full weighted-rendezvous assignment for 2,000/4,000/8,000 shards x 10/50/100 active nodes. | `Elements(shards * nodes)` = candidate rendezvous scores/s. Divide by `shards * nodes` for recomputes/s. |
| `wal` | One group-commit append for 1/32/256-record batches, once with `AckMode::Fsync` and once with `AckMode::Upload` against `MemoryStore`. | Two registrations per case: `Elements(batch)` = records/s and `Bytes(encoded frame bytes)` = MiB/s. |
| `recovery` | Snapshot covering 90% of a 100k/500k/1M-record log, then `recover_into` loads the snapshot and replays the 10k/50k/100k-record tail. | Two registrations per replay size: `Elements(replayed records)` = records/s and `Bytes(uploaded WAL object bytes)` = bytes/s. |
| `e2e_likes` | One single-node `ShardManager` with four shards; mixed like/unlike ingest into a real WAL, uploader, plan engine and result store, plus closed-window queries. | Ingest uses `Elements(batch)` = events/s. Queries are latency measurements (time per query). |
| `snapshot_codec` | `Snapshot::encode` and `Snapshot::decode` for engine state with 1,000/10,000 groups. | `Elements(groups)` = groups/s. |

All routines call `criterion::black_box` on inputs or outputs. World construction
(rings, WALs, snapshots, preloaded populations) happens before Criterion starts.
Where a case needs a fresh object per iteration, `iter_batched` creates it in
setup so the setup cost is not part of the timed routine.

#### Placement

The ring has active members of equal weight and no rules, pins or overrides.
`placement` calls `RendezvousPlacement::assign`, so it includes the per-call rule
compilation that the product's public path performs. Warm-up checks that every
shard gets an owner.

#### WAL append

Each fsync case opens a fresh `LocalWal` per timed iteration; each upload case
gets a fresh `MemoryStore` and `Uploader`. That keeps a batch from measuring a
growing file or an increasingly large in-memory store. Upload cases include
object encoding and compression because that is what upload acknowledgement
means. The fsync cases perform exactly one `sync_data` per batch, as
`AckMode::Fsync` specifies.

#### Recovery

The fixture claims a shard manifest, captures and publishes the 90% snapshot,
uploads the remaining 10% as immutable WAL objects, and measures only
`recover_into`. Before timing it performs one recovery and asserts that the
resulting engine state is byte-for-byte identical to a clean replay of all
records. The in-memory object store means this measures code and allocation cost,
not S3 or network latency.

#### End-to-end likes

The plan is a five-minute tumbling window grouped by `user_id`, with `likes`,
`unlikes` and event count. Setup preloads 512 users x four windows x four events
per user per window (8,192 events), then advances the watermark so those windows
are closed. Ingest appends mixed like/unlike batches under fsync acknowledgement.
`query_window` reads the closed window range; `query_user` reads one closed
window and selects one user's row on the client. The query API has no group
filter, so the per-user case is a latency proxy that includes the window scan.
It is not a server-side per-user index.

#### Snapshot codec

The engine state is built with all groups in one window, so the encoded payload
is dominated by the group/accumulator state rather than window churn. The decode
case reads a blob encoded once before the timed loop and validates the container,
decompresses zstd and checks the CRC32C.

### Local Criterion run

Measured on the same shared QEMU VM as the baseline above (2 vCPU, 1.9 GiB RAM,
Linux 6.12, `rustc`/`cargo` 1.100.1, workspace `release` profile). These are
**short single runs**, not the default 3-second measurement, and are useful only
as a sanity check that the targets compile, run and produce plausible orders of
magnitude. The machine and conditions are noisy.

The runs below used the short mode on each target:

```sh
CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-criterion \
  cargo bench -p aggbalancer-bench --bench <target> -- \
    --sample-size 10 --measurement-time 1 --warm-up-time 0.2 --noplot
```

Every target was exercised; the default 5-second measurement was skipped. The
medians are shown. Criterion's `Throughput::Bytes` column is binary **MiB/s**
(2^20 bytes), not decimal MB/s.

#### Placement (`Elements(shards * nodes)`)

| Shards | Nodes | Median | Candidate scores/s | Recomputes/s |
|-------:|------:|-------:|-------------------:|-------------:|
| 2,000 | 10 | 6.060 ms | 3.3005 M/s | 165.0 |
| 2,000 | 50 | 29.039 ms | 3.4437 M/s | 34.4 |
| 2,000 | 100 | 43.552 ms | 4.5922 M/s | 23.0 |
| 4,000 | 10 | 9.329 ms | 4.2875 M/s | 107.2 |
| 4,000 | 50 | 50.569 ms | 3.9550 M/s | 19.8 |
| 4,000 | 100 | 101.82 ms | 3.9284 M/s | 9.8 |
| 8,000 | 10 | 19.911 ms | 4.0178 M/s | 50.2 |
| 8,000 | 50 | 93.832 ms | 4.2629 M/s | 10.7 |
| 8,000 | 100 | 171.48 ms | 4.6653 M/s | 5.8 |

The roughly flat candidate-score rate (about 3.3-4.7 million scores/s) is the
useful signal; wall time scales with shards x nodes.

#### WAL append (`records/s` and `MiB/s`)

| Batch | Ack | Records/s | MiB/s |
|------:|-----|-----------:|------:|
| 1 | fsync | 24,245 | 3.59 |
| 1 | upload | 51,344 | 6.55 |
| 32 | fsync | 631,550 | 80.46 |
| 32 | upload | 54,276 | 7.13 |
| 256 | fsync | 2,418,600 | 250.50 |
| 256 | upload | 172,590 | 23.16 |

Fsync amortises well across a batch. Upload acknowledgement is slower here
because every batch pays an object encode, zstd compression and a store write;
the local `MemoryStore` is not a network object store, so this is a lower bound
on real upload-ack latency, not an S3 estimate.

#### Recovery (`records/s` and `MiB/s`)

| Log records | Replayed | Median | Replay records/s | Log MiB/s |
|------------:|---------:|-------:|-----------------:|----------:|
| 100,000 | 10,000 | 5.771 ms | 1,732,700 | 8.98 |
| 500,000 | 50,000 | 28.564 ms | 1,750,500 | 9.34 |
| 1,000,000 | 100,000 | 57.892 ms | 1,727,400 | 8.83 |

The replay rate is flat at about 1.7 million records/s across the three tail
sizes, and wall time scales linearly with the tail. Snapshot-plus-tail
correctness was checked once per fixture before timing.

#### End-to-end likes

| Case | Median | Rate |
|------|-------:|-----:|
| Ingest, 128-event mixed batch | 3.219 ms | 39,766 events/s |
| Query, four closed windows | 13.743 ms | 72.8 queries/s |
| Query, one window + client-side user select | 3.982 ms | 251.1 queries/s |

The ingest rate includes the manager's per-batch validation (snapshot/restore of
the engine), local WAL append, uploader submission, plan application and closed
window result writes. Query latency is read-only and against a warm in-memory
object store.

#### Snapshot codec

| Groups | Encode | Decode | Encode groups/s | Decode groups/s |
|-------:|-------:|-------:|----------------:|----------------:|
| 1,000 | 159.25 µs | 80.93 µs | 6.28 M/s | 12.36 M/s |
| 10,000 | 1.944 ms | 633.42 µs | 5.14 M/s | 15.79 M/s |

The decode side is faster because the blob is already resident in memory and
zstd decompression is cheaper than compression at this compression level.

### Criterion limitations

- These are short, single-process runs on a shared VM. Confidence intervals
  from a 10-sample run are wide; use the default run for anything that will be
  compared or tracked.
- The WAL and shard-manager workloads do real local fsyncs, so results depend on
  the filesystem behind `AGG_BENCH_TMPDIR`.
- Recovery and all object-store writes use `MemoryStore`; network latency,
  throttling and S3 semantics are out of scope for this suite.
- `e2e_likes` is a single-node, single-process workload. It does not exercise
  forwarding, coordination, failover or multiple nodes.
- The per-user query case includes a client-side scan of one closed window
  because the current query API has no group filter. Treat it as a proxy, not a
  server-side index measurement.
- Targets remain future work. These numbers are regression baselines.

