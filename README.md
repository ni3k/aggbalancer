# aggbalancer

A multi-node, object-storage-backed stream aggregator: HTTP ingest, SQL-defined
tumbling-window aggregations, durable logs on object storage, and metrics-driven
shard rebalancing.

The design is written down before the code. Read [`docs/architecture.md`](docs/architecture.md)
first; it is the source of truth for scope, data flow and failure behaviour.

## Status

v0 is under construction. Work is tracked in the issue tracker; the graph below
is the dependency order from the architecture doc.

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
| 9 | Shard manifest and fencing | 🚧 in progress | [#9](https://github.com/ni3k/aggbalancer/issues/9) |
| 10 | Snapshots and recovery | ✅ done | [#10](https://github.com/ni3k/aggbalancer/issues/10) |
| 11 | Compaction and garbage collection | ✅ done | [#11](https://github.com/ni3k/aggbalancer/issues/11) |
| 12 | Plan and execution engine | ✅ done | [#12](https://github.com/ni3k/aggbalancer/issues/12) |
| 13 | SQL front-end | ✅ done | [#13](https://github.com/ni3k/aggbalancer/issues/13) |
| 14 | Results sink and query API | ✅ done | [#14](https://github.com/ni3k/aggbalancer/issues/14) |
| 15 | HTTP ingest and forwarding | ✅ done | [#15](https://github.com/ni3k/aggbalancer/issues/15) |
| 16 | Shard lifecycle | ✅ done | [#16](https://github.com/ni3k/aggbalancer/issues/16) |
| 17 | Load reports and balancer | ✅ done | [#17](https://github.com/ni3k/aggbalancer/issues/17) |
| 18 | CLI | ✅ done | [#18](https://github.com/ni3k/aggbalancer/issues/18) |
| 19 | Simulation harness | 🚧 in progress | [#19](https://github.com/ni3k/aggbalancer/issues/19) |
| 20 | Benchmarks and metrics endpoint | ✅ done | [#20](https://github.com/ni3k/aggbalancer/issues/20) |
| 21 | Node daemon wiring | ✅ done | [#21](https://github.com/ni3k/aggbalancer/issues/21) |
| 22 | Wire balancer into the daemon | 🚧 in progress | [#22](https://github.com/ni3k/aggbalancer/issues/22) |

After #1, tracks 2, 4, 7 and 12 can proceed in parallel. #16 is the integration
point where the storage, compute and control tracks meet.

## Repository layout

```
crates/
  core/       shared contracts: ids, ring document, rules, object-store seam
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
  sim/        deterministic multi-node simulation harness
bin/
  aggbalancerd/    node daemon
  aggbalancerctl/  operator CLI
docs/
  architecture.md
  bucket-layout.md
  formats/
```

## Development

Requires a recent stable Rust toolchain (edition 2024).

```sh
cargo check --workspace
cargo test --workspace
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
```

## Design invariants

These hold at every point in time and are enforced by the simulation harness:

1. No acknowledged event is missing from the state.
2. No shard has two writers whose writes were both accepted.
3. Recovered state equals a clean replay.
4. Replay never exceeds the configured budget.

## License

Apache-2.0.
