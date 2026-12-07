# aggbalancer

A multi-node, object-storage-backed stream aggregator: HTTP ingest, SQL-defined
tumbling-window aggregations, durable logs on object storage, and metrics-driven
shard rebalancing.

The design is written down before the code. Read [`docs/architecture.md`](docs/architecture.md)
first; it is the source of truth for scope, data flow and failure behaviour.

## Status

v0 and v0.1 are complete; all tracked issues are closed. The first table is the
original dependency order from the architecture doc.

| # | Area | Status | Issue |
|---|------|--------|-------|
| 1 | Skeleton and contracts | ✅ done | [#1](https://github.com/ni3k/aggbalancer/issues/1) |
| 2 | Placement function | ✅ done | [#2](https://github.com/ni3k/aggbalancer/issues/2) |
| 3 | Rules | ✅ done | [#3](https://github.com/ni3k/aggbalancer/issues/3) |
| 4 | Object store adapters | ✅ done | [#4](https://github.com/ni3k/aggbalancer/issues/4) |
| 5 | Leases and ring document | ✅ done | [#5](https://github.com/ni3k/aggbalancer/issues/5) |
| 6 | Controller | ✅ done | [#6](https://github.com/ni3k/aggbalancer/issues/6) |
| 7 | Local WAL | ✅ done | [#7](https://github.com/ni3k/aggbalancer/issues/7) |
| 8 | WAL object format and uploader | ✅ done | [#8](https://github.com/ni3k/aggbalancer/issues/8) |
| 9 | Shard manifest and fencing | ✅ done | [#9](https://github.com/ni3k/aggbalancer/issues/9) |
| 10 | Snapshots and recovery | ✅ done | [#10](https://github.com/ni3k/aggbalancer/issues/10) |
| 11 | Compaction and garbage collection | ✅ done | [#11](https://github.com/ni3k/aggbalancer/issues/11) |
| 12 | Plan and execution engine | ✅ done | [#12](https://github.com/ni3k/aggbalancer/issues/12) |
| 13 | SQL front-end | ✅ done | [#13](https://github.com/ni3k/aggbalancer/issues/13) |
| 14 | Results sink and query API | ✅ done | [#14](https://github.com/ni3k/aggbalancer/issues/14) |
| 15 | HTTP ingest and forwarding | ✅ done | [#15](https://github.com/ni3k/aggbalancer/issues/15) |
| 16 | Shard lifecycle | ✅ done | [#16](https://github.com/ni3k/aggbalancer/issues/16) |
| 17 | Load reports and balancer | ✅ done | [#17](https://github.com/ni3k/aggbalancer/issues/17) |
| 18 | CLI | ✅ done | [#18](https://github.com/ni3k/aggbalancer/issues/18) |
| 19 | Simulation harness | ✅ done | [#19](https://github.com/ni3k/aggbalancer/issues/19) |
| 20 | Benchmarks and metrics endpoint | ✅ done | [#20](https://github.com/ni3k/aggbalancer/issues/20) |
| 21 | Node daemon wiring | ✅ done | [#21](https://github.com/ni3k/aggbalancer/issues/21) |
| 22 | Wire balancer into the daemon | ✅ done | [#22](https://github.com/ni3k/aggbalancer/issues/22) |

Issues #1-#20 are the original plan; #21 and #22 cover daemon wiring and the
end-to-end load-report/balancer path that the plan left implicit.

### v0.1 additions

| # | Area | Status | Issue |
|---|------|--------|-------|
| 23 | Grafana dashboard + ingest metrics | ✅ done | [#23](https://github.com/ni3k/aggbalancer/issues/23) |
| 24 | Like/unlike example app + e2e tests | ✅ done | [#24](https://github.com/ni3k/aggbalancer/issues/24) |
| 25 | Criterion benchmark suite | ✅ done | [#25](https://github.com/ni3k/aggbalancer/issues/25) |

## Repository layout

```
crates/
  core/       shared contracts: ids, ring document, rules, object-store seam
  manifest/   shard manifests, epochs, seals and writer fencing
  placement/  pure weighted-rendezvous assignment
  rules/      rule schema, validation and matching
  objstore/   in-memory (fault injection), local directory, S3 adapters
  coord/      leases, ring compare-and-swap, watch/poll
  wal/        local log + uploaded log-object format
  snapshot/   shard state snapshots
  shard/      shard lifecycle: acquire, recover, serve, hand over
  plan/       Source -> Transform -> Filter -> Window -> Aggregate -> Sink
  sql/        SQL front-end that compiles to plans
  ingest/     HTTP ingest and owner forwarding
  balancer/   load reports and metrics-driven shard moves
  metrics/    Prometheus registry and /metrics router
  sim/        deterministic multi-node simulation harness
  bench/      placement, WAL and recovery baseline benchmarks
bin/
  aggbalancerd/    node daemon
  aggbalancerctl/  operator CLI
examples/
  likes/           like/unlike demo service with e2e scenarios
ops/
  observability/   docker-compose Prometheus + Grafana stack
docs/
  architecture.md
  bucket-layout.md
  observability.md
  benchmarks.md
  formats/
```

## Quick start

```sh
# one node, local object store, bootstrap a 4096-shard ring
cargo run -p aggbalancerd -- --init --node-id n1 \
  --store local:./data --wal-dir ./wal --bind 127.0.0.1:8080

curl -X POST http://127.0.0.1:8080/ingest/demo/events \
  -H 'content-type: application/x-ndjson' \
  --data-binary '{"ts":1700000000000,"id":"e1"}'

curl 'http://127.0.0.1:8080/query/events_count?tenant=demo&stream=events&from=0&to=2000000000000'
curl http://127.0.0.1:8080/metrics
```

The daemon runs a minimal 60-second `count(*)` plan; the SQL front-end and plan
builder are available as libraries for a richer configuration.

## Example: likes

A runnable like/unlike service that compiles a SQL view, writes through the
shard runtime and answers windowed questions:

```sh
cargo run -p aggbalancer-example-likes -- --bind 127.0.0.1:8090

curl -X POST http://127.0.0.1:8090/likes \
  -H 'content-type: application/json' \
  -d '{"id":"e1","user_id":"alice","post_id":"p1","action":"like","ts":1700000000000}'

curl 'http://127.0.0.1:8090/users/alice/likes?minutes=25'
```

See [`examples/likes/README.md`](examples/likes/README.md).

## Observability

Prometheus + Grafana are provisioned from `ops/observability/`:

```sh
cargo run -p aggbalancerd -- --bind 0.0.0.0:8080
cd ops/observability && docker compose up -d
# Grafana http://localhost:3000 (admin/admin), dashboard "aggbalancer"
```

See [`docs/observability.md`](docs/observability.md).

## Development

Requires a recent stable Rust toolchain (edition 2024).

```sh
cargo check --workspace
cargo test --workspace
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo run -p aggbalancer-bench -- --smoke

# statistical benchmarks (Criterion)
cargo bench -p aggbalancer-bench -- --sample-size 10 --measurement-time 1 --warm-up-time 0.2
```

CI is defined in [`docs/ci.yml`](docs/ci.yml). It lives outside
`.github/workflows/` because the current token lacks the `workflow` scope; copy
it to `.github/workflows/ci.yml` after `gh auth refresh -s workflow`.

## Design invariants

These hold at every point in time and are enforced by the simulation harness:

1. No acknowledged event is missing from the state.
2. No shard has two writers whose writes were both accepted.
3. Recovered state equals a clean replay.
4. Replay never exceeds the configured budget.

## Security

v0 is experimental and has not had an independent security review. Report
vulnerabilities privately through GitHub's Security tab; see
[`SECURITY.md`](SECURITY.md). Please do not open a public issue for a security
problem.

## License

Apache-2.0.
