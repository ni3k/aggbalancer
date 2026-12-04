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
