# aggbalancer

**Windowed stream aggregation on object storage.**

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)
[![Rust](https://img.shields.io/badge/rust-edition%202024-orange.svg)](https://www.rust-lang.org/)

aggbalancer ingests NDJSON events, aggregates them with a small SQL dialect over
event-time tumbling windows, and keeps both the durable log and cluster state in
S3-compatible object storage. Nodes own shards, execute queries locally, and fail
over through compare-and-swap fencing instead of a separate consensus cluster.

It is built for per-tenant operational questions — counts, sums, averages and
latency percentiles over recent windows — where running Kafka, Flink and
ZooKeeper is more machinery than the problem needs.

```
client ──▶ any node ──▶ shard owner ──▶ local WAL ──▶ object store
                              │
                              ├──▶ in-memory open windows ──▶ query
                              └──▶ closed windows ─────────▶ results/
```

## Why this shape

- **The bucket is the durable dependency.** Logs, snapshots, leases, manifests
  and the ring document all live in object storage. There is no database to
  operate and no cross-node disk to replicate.
- **One tenant stream is one shard.** `shard = xxhash64(tenant, stream) mod N`
  means every per-tenant query is local to one node.
- **Ownership is one conditional write.** Claiming or releasing a shard is a
  compare-and-swap on a small manifest; the epoch fences stale writers.
- **Placement is a pure function.** Every node derives the same assignment from
  the ring document, so no assignment is shipped over the network.
- **Rebalancing moves shards, not data streams.** The balancer writes overrides
  for hot shards; the shard lifecycle performs a snapshot-and-handover.

## Features

- **Ingest:** HTTP NDJSON, forwarding to the shard owner, bounded backpressure,
  per-shard event-ID deduplication, upload or fsync acknowledgement per stream.
- **SQL:** `CREATE STREAM`, `CREATE VIEW`, `SELECT`, `WHERE`, `GROUP BY`,
  `TUMBLE`, `count`/`sum`/`min`/`max`/`avg`, arithmetic, comparisons, `CASE`
  and string functions.
- **Storage:** crash-safe local WAL with group commit; compressed WAL objects
  with per-shard range reads; snapshots; compaction and garbage collection.
- **Control plane:** leases, ring compare-and-swap, controller election,
  weighted rendezvous placement, declarative rules and metrics-driven shard
  moves.
- **Operations:** node daemon, operator CLI, Prometheus metrics, a provisioned
  Grafana dashboard, deterministic multi-node simulation and Criterion
  benchmarks.

## How it works

### Write path

1. A client POSTs NDJSON to any node.
2. The node computes the shard and forwards the batch if it is not the owner.
3. The owner appends to its local WAL and performs one group commit.
4. The owner applies the events to its in-memory aggregation state.
5. The WAL batch is uploaded as a compressed object.
6. The client is acknowledged after the upload (default) or after the local
   fsync when a stream rule requests `ack: fsync`.

### Read path

A query routes to the shard owner. It returns **open** windows from memory and
**closed** windows from the `results/` objects, merged by window and group key.
Closed results are keyed by `(view, window, group)`, so replay after recovery
overwrites rather than duplicates.

### Storage layout

| Key | Purpose |
|-----|---------|
| `cluster/ring` | Members, weights, rules, pins, frozen shards and balancer limits |
| `cluster/ring-history/<v>` | Every previous ring version, for audit and rollback |
| `nodes/<id>/lease` | Heartbeat, address and incarnation |
| `nodes/<id>/load` | Per-shard events/s, bytes/s, CPU, state size and upload lag |
| `wal/<node>/<inc>/<seq>` | Uploaded log blocks, compressed with a footer index |
| `shards/<id>/manifest` | Owner, epoch, snapshot pointer and covered log position |
| `shards/<id>/snap/<epoch>-<n>` | Snapshot of aggregation state |
| `results/<view>/<shard>/<window>` | Closed-window results |

The full layout and on-object formats are specified in
[`docs/bucket-layout.md`](docs/bucket-layout.md) and
[`docs/formats/`](docs/formats/).

### Ownership and failure

A node rewrites its lease every 3s. Observers declare it dead after 10s without
a counter change, using their own monotonic clock — wall clocks are never
compared across machines. The controller removes the dead member from the ring.

A new owner seals the dead node's WAL, loads the latest snapshot, replays only
the blocks after the covered position, and claims the manifest with a
compare-and-swap that raises the epoch. If the "dead" node is actually alive, its
next upload collides with the seal and its manifest write fails; it stops
acknowledging and restarts as a new incarnation.

### Rebalancing

Each node writes a load report every 10s. The controller computes each node's
load relative to its weight; when a node is more than the configured tolerance
away from its share, it moves the hottest movable shards to the coldest eligible
nodes. Frozen and pinned shards are skipped, and moves are limited by a
per-minute cap, a per-shard cooldown and a minimum improvement margin so shards
do not bounce. Decisions are applied as ordinary ring compare-and-swaps.

### Joining and leaving

Nodes never add themselves to the ring. A new node starts, publishes its lease,
and an operator (or an autoscaler calling the CLI) explicitly registers it:

```sh
# on the new VM: same object store, unique node id, routable advertised address
aggbalancerd --store local:/shared/data --node-id n2 --bind 10.0.0.12:8080

# once its lease is live
aggbalancerctl --store local:/shared/data node add n2 10.0.0.12:8080 --weight 1.0
```

`node add` requires a live lease by default and refuses a stale one; `--force`
exists only for controlled pre-registration. Adding the member changes the ring,
every node recomputes placement, and roughly `1/(n+1)` of shards move to the new
node through the normal snapshot-and-handover path. The balancer can then move
additional hot shards after load reports arrive.

To take a node out:

```sh
aggbalancerctl --store local:/shared/data node drain n2
aggbalancerctl --store local:/shared/data node remove n2
```

`node drain` marks the member draining and waits for placement to show zero
shards. `node remove` additionally verifies that the node owns no manifests and
is not referenced by rules or pins before deleting it from the ring.

## SQL

```sql
CREATE STREAM requests (route STRING, latency_ms DOUBLE, ts TIMESTAMP);

CREATE VIEW slow_routes AS
SELECT route, count(*), avg(latency_ms), max(latency_ms)
FROM requests
WHERE latency_ms > 100
GROUP BY route, TUMBLE(ts, INTERVAL '1' MINUTE);
```

This compiles to a plan tree:

```
Source -> Transform -> Filter -> Window -> Aggregate -> Sink
```

The engine executes only plans. Time is event time: a shard's watermark is the
highest event time seen minus the allowed lateness, so replaying the same data
reproduces exactly the same windows.

## Quick start

```sh
# one node, local object store, bootstrap a 4096-shard ring
cargo run -p aggbalancerd -- --init --node-id n1 \
  --store local:./data --wal-dir ./wal --bind 127.0.0.1:8080
```

```sh
curl -X POST http://127.0.0.1:8080/ingest/demo/events \
  -H 'content-type: application/x-ndjson' \
  --data-binary '{"ts":1700000000000,"id":"e1"}'

curl 'http://127.0.0.1:8080/query/events_count?tenant=demo&stream=events&from=0&to=2000000000000'
curl http://127.0.0.1:8080/metrics
```

The daemon serves a minimal 60-second `count(*)` plan. The SQL front-end and
plan builder are available as libraries for richer views.

## Example: likes and unlikes

[`examples/likes`](examples/likes) is a runnable service that compiles a real
SQL view, writes through the shard runtime and answers windowed questions:

```sh
cargo run -p aggbalancer-example-likes -- --bind 127.0.0.1:8090
```

```sh
curl -X POST http://127.0.0.1:8090/likes \
  -H 'content-type: application/json' \
  -d '{"id":"e1","user_id":"alice","post_id":"p1","action":"like","ts":1700000000000}'

# how many net likes does alice have in the last 25 minutes?
curl 'http://127.0.0.1:8090/users/alice/likes?minutes=25'
```

It answers all-time and ranged net likes, per-post counts and user/post
breakdowns. The end-to-end tests cover all of those, duplicate ids, unlikes,
window boundaries, HTTP and restart persistence.

## Observability

The daemon exposes Prometheus metrics at `/metrics`: ingest rates by result,
upload/fsync ack latency, shard state counts, upload lag, snapshot and replay
cost, GC reclaimed bytes, imbalance ratio, desired nodes and balancer moves.

A Prometheus + Grafana stack with a provisioned dashboard lives in
[`ops/observability`](ops/observability):

```sh
cargo run -p aggbalancerd -- --bind 0.0.0.0:8080
cd ops/observability && docker compose up -d
# Grafana: http://localhost:3000 (admin/admin), dashboard "aggbalancer"
```

See [`docs/observability.md`](docs/observability.md).

## Performance

Baselines from a 2-vCPU QEMU VM (single run, release profile — directional, not
capacity guarantees):

| Workload | Result |
|----------|--------|
| Placement recompute, 4096 shards × 100 nodes | ~100 ms |
| WAL append, 256-record batches with fsync | 149k records/s · 19 MB/s |
| Recovery, 100k-record log (90k replayed after snapshot) | ~98 ms · 920k records/s |
| End-to-end like/unlike ingest (short Criterion run) | ~40k events/s |
| Snapshot codec, 10k groups | 1.9 ms encode · 0.6 ms decode |

The full methodology, Criterion targets and reproduction commands are in
[`docs/benchmarks.md`](docs/benchmarks.md).

## Design guarantees

The simulation harness checks these after every step, against real shard
runtimes as well as the model:

1. No acknowledged event is missing from the state.
2. No shard has two writers whose writes were both accepted.
3. Recovered state equals a clean replay.
4. Replay never exceeds the configured budget.

## Status and limits

v0.1 is **experimental**. It has 313 passing tests, a clean `cargo audit`, and
live S3-compatible conformance, but it has not had an independent security
review or a multi-host soak test.

Known v0 limits:

- One stream per shard; a single hot stream is not split across nodes.
- Cross-tenant queries are out of scope.
- The daemon uses a fixed `count(*)` plan; SQL is a library API today.
- Cross-node query forwarding is not wired (ingest forwarding is).
- Snapshots are full, not incremental; there is no long-term raw-event archive.
- Real AWS S3 and MinIO have not been exercised; conformance ran against a
  RustFS S3-compatible endpoint.
- CI workflow is not committed yet (see Development).

## Workspace

| Path | What it is |
|------|------------|
| `crates/core`, `manifest`, `placement`, `rules` | Contracts, ring, shard manifests, placement and rules |
| `crates/objstore`, `wal`, `snapshot` | Object-store adapters, local/uploaded WAL, snapshots and GC |
| `crates/plan`, `sql` | Plan engine, accumulators and SQL front-end |
| `crates/coord`, `shard`, `balancer` | Leases, controller, shard lifecycle and rebalancing |
| `crates/ingest`, `metrics` | HTTP ingest/forwarding and Prometheus metrics |
| `crates/sim`, `bench` | Deterministic simulation and Criterion benchmarks |
| `bin/aggbalancerd`, `bin/aggbalancerctl` | Node daemon and operator CLI |
| `examples/likes` | Runnable like/unlike service |
| `ops/observability` | Prometheus + Grafana stack |

## Documentation

- [`docs/architecture.md`](docs/architecture.md) — scope, data flow, failure behaviour
- [`docs/bucket-layout.md`](docs/bucket-layout.md) — every object key and its semantics
- [`docs/formats/`](docs/formats/) — ring, WAL and snapshot formats
- [`docs/observability.md`](docs/observability.md) — metrics stack and dashboard
- [`docs/benchmarks.md`](docs/benchmarks.md) — benchmark methodology and results

## Development

Requires a recent stable Rust toolchain (edition 2024).

```sh
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace

cargo run -p aggbalancer-bench -- --smoke
cargo bench -p aggbalancer-bench -- --sample-size 10 --measurement-time 1 --warm-up-time 0.2
```

CI is defined in [`docs/ci.yml`](docs/ci.yml). It lives outside
`.github/workflows/` because the publishing token lacks the `workflow` scope;
copy it there after `gh auth refresh -s workflow`.

Project history is tracked in the [issue tracker](https://github.com/ni3k/aggbalancer/issues)
and the `v0` / `v0.1` milestones.

## Security

v0 is experimental and has not had an independent security review. Report
vulnerabilities privately through GitHub's Security tab; see
[`SECURITY.md`](SECURITY.md). Please do not open a public issue for a security
problem.

## License

Apache-2.0.
