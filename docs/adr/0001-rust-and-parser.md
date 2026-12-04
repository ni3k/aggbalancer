# ADR 0001: Rust, with a hand-written SQL parser

Status: accepted (2026-12-04)

## Context

The architecture was written assuming Go: the repository layout named Go
packages and the SQL section offered Vitess's parser. The repository was created
as a Rust project, and the stack decision is Rust.

## Decision

- Implement the cluster as a Rust Cargo workspace, one crate per architectural
  package (`crates/placement`, `crates/wal`, …), mirroring the issue groups.
- Write a small recursive-descent parser for the SQL subset in `crates/sql`
  instead of using a Go parser. The accepted statements are `CREATE STREAM`,
  `CREATE VIEW`, `SELECT` with `WHERE`, `GROUP BY` and `TUMBLE`, and the
  aggregates `count`, `sum`, `min`, `max`, `avg`.
- Keep crates depending only on `aggbalancer-core` (the contracts from issue #1)
  so tracks can be developed and tested in parallel.

## Consequences

- No Vitess parser; the subset is small enough that a hand-written parser is
  cheaper than embedding another runtime.
- Property tests and the simulation harness use Rust's test framework with
  `rand` seeded runs.
- The object-store seam is an `async_trait` trait, so adapters can be swapped in
  tests without a network.
