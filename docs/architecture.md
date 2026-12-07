# Architecture

This document is the design of record for v0. Issues reference it by section.

## 1. Scope of v0

In scope:

- Multi-node cluster with shard placement, operator rules and automatic failover.
- HTTP ingest.
- SQL-defined tumbling-window aggregations.
- Durable log with compression, snapshots and compaction.
- Metrics-driven rebalancing.
- A simulation test harness.

Out of scope:

- Other ingest protocols and other query languages (the interfaces exist; only
  one implementation each).
- Cross-tenant queries.
- Splitting a single hot stream across nodes.
- Incremental snapshots.
- Launching nodes itself (it only exposes a `desired_nodes` metric for an
  autoscaler).

## 2. Concepts

| Term | Meaning |
|------|---------|
| Stream | A named, typed sequence of events belonging to one tenant |
| Shard | One of a fixed number of buckets (default 4096, set at cluster creation). `shard = xxhash64(tenant, stream) mod N` |
| Owner | The single node currently allowed to process a shard |
| Ring document | One versioned object holding members, weights, rules and shard overrides; its version is the cluster epoch |
| Incarnation | A number a node increments every time it starts; a restarted node is a new writer |
| Shard manifest | One small object per shard holding owner, epoch, latest snapshot and the log position that snapshot covers |

All events of one tenant's stream land in one shard, so every per-tenant query
is local to one node.

## 3. Data flow

Write path:

1. A client POSTs NDJSON to any node.
2. The node computes the shard and forwards the batch to the owner if it is not
   the owner.
3. The owner appends to its local WAL.
4. The owner applies the events to the in-memory aggregation state.
5. The WAL batch is uploaded.
6. The client is acknowledged, either after step 5 (default) or after the fsync
   in step 3 (per-stream rule).

Read path: `GET /query/<view>?tenant=…` routes to the shard owner. It returns
open windows from memory and closed windows from result files.

## 4. Placement

The signature is `assign(members, weights, rules, overrides, shardCount) ->
[]NodeId`. It is pure and deterministic, and every node computes it locally from
the ring document.

It works in this order:

1. Remove draining and dead nodes from the candidates.
2. For shards belonging to a pinned tenant, restrict the candidates to the pinned
   nodes. The coordinator materializes these pins into `shard_pins`, because the
   placement function sees shard ids rather than tenant names.
3. If a valid override exists for the shard (its target is alive and allowed),
   use it.
4. Otherwise use weighted rendezvous hashing: score each candidate
   `weight / -ln(hash(shard, node))` and take the highest.

Properties to test:

- Removing a node moves only that node's shards.
- Adding a node takes about `1/n` of the shards.
- Shard share tracks weight within a tolerance.
- The output is identical across runs and across machines.

Cost: 4096 shards × 100 nodes is about 400k hashes per recompute, so
performance is not a concern here.

## 5. Rules

Rules are declarative, validated on write and stored in the ring document.

```yaml
rules:
  - match: {tenant: acme}
    pin: {nodes: [n7, n8, n9]}       # dedicated nodes
  - match: {tenant: acme, stream: audit}
    ack: fsync                        # default is upload
  - match: {node: n3}
    weight: 2.0                       # twice the capacity
  - match: {tenant: globex}
    autobalance: false                # the balancer never moves these shards
  - match: {tenant: initech}
    reserve: {nodes: 4, from: 2027-01-10T00:00Z, until: 2027-01-12T00:00Z}

balancer:
  max_moves_per_minute: 8
  shard_cooldown: 10m
  imbalance_tolerance: 0.15
```

Operator changes and balancer changes are the same operation: a compare-and-swap
on the ring document. A CLI (`ctl rules apply`, `ctl ring show`, `ctl shard
move`, `ctl node drain`) wraps it.

## 6. Coordination on object storage

Bucket layout:

```
cluster/ring                      # ring document, updated by compare-and-swap
cluster/ring-history/<version>    # every past version, for audit and rollback
cluster/controller                # controller lease
nodes/<id>/lease                  # address, incarnation, heartbeat counter
nodes/<id>/load                   # per-shard load report
wal/<node>/<incarnation>/<seq>    # uploaded log objects, written put-if-absent
shards/<id>/manifest              # owner, epoch, snapshot pointer, covered log position
shards/<id>/snap/<epoch>-<n>      # snapshots
results/<view>/<shard>/<window>   # closed-window results
```

Leases:

- A node rewrites its lease every 3s with an incremented counter.
- An observer declares the node dead when the counter has not changed for 10s on
  the observer's own monotonic clock.
- No wall clocks are compared across machines. Clocks affect only how fast a
  death is noticed, never correctness.

Controller: one node holds the controller lease. It removes dead nodes from the
ring document and runs the balancer. If it dies, another node takes the lease the
same way.

Watching: object stores have no watch, so nodes poll the ring document every
second with a conditional GET.

Fencing is what makes failover safe:

- **Takeover:** a new owner claims a shard with a compare-and-swap on the shard
  manifest, raising the epoch. The old owner's next manifest write fails and it
  stops serving the shard.
- **Sealing:** before replaying a dead node's log, the new owner writes a seal
  object at the next sequence number of that node's WAL, using put-if-absent. If
  the "dead" node is in fact alive and slow, its next upload collides with the
  seal. It then knows it is fenced, acknowledges nothing further, and restarts as
  a new incarnation.

Rough S3 cost per node per month:

| Activity | Cost |
|----------|------|
| Heartbeats | about $4 |
| Ring polling | about $1 |
| WAL uploads at a constant 250ms flush interval | about $50 |

The flush interval is the knob that trades cost against latency. Idle nodes
upload nothing.

## 7. Storage

Local WAL:

- Append-only files on local disk with length-prefixed records: shard, sequence,
  event time, optional event ID, payload.
- Group commit: one fsync per batch.
- On restart, any tail that was never uploaded is re-ingested through the normal
  write path and deduplicated by event ID.

Uploaded WAL objects:

- One object per node per flush (every 250ms or 8 MB, whichever comes first),
  holding records for all of that node's shards.
- Records are grouped by shard into blocks of about 256 KB, each zstd-compressed
  with a CRC32C.
- A footer index lists, per block, the shard and the sequence range. A recovering
  node fetches only the blocks for its shard with range requests.

Snapshots:

- A snapshot is the shard's aggregation state, sorted and zstd-compressed, plus
  the log position it covers. It is committed by a compare-and-swap on the shard
  manifest.
- Trigger: more than 64 MB of that shard's log, or 60s, since the last snapshot,
  and only if the shard has changed. Both numbers are configurable; they are the
  replay budget.
- Recovery: read the manifest, load the snapshot, seal the previous owner's WAL
  if it died, then replay only the blocks after the covered position.

Planned handover:

1. The owner stops accepting events for the shard.
2. It flushes and snapshots.
3. It marks the manifest released.
4. The new owner claims it and loads the snapshot, with nothing to replay.

Ingest for that shard holds for up to a bounded time, then returns a retryable
error.

Compaction and deletion (background):

- A WAL object is deleted once every shard with records in it has a snapshot
  covering past it.
- An idle shard that is holding back deletion gets a forced snapshot.
- Old snapshots are deleted after the next one commits.
- Objects uploaded by a fenced node are orphans and are garbage-collected.

State size: when a window closes, its result is written to `results/` and its
state is dropped. State therefore stays proportional to open windows, not
history.

Not in v0:

- A long-term raw-event archive (per-shard compressed segments, so a query added
  later can backfill).
- Incremental snapshots.
- Trained zstd dictionaries per stream.

## 8. Compute

Plan: a small tree of `Source -> Transform -> Filter -> Window -> Aggregate ->
Sink`. Every front-end compiles to it, and the engine executes only plans.

SQL in v0:

```sql
CREATE STREAM requests (route STRING, latency_ms DOUBLE, ts TIMESTAMP);

CREATE VIEW slow_routes AS
SELECT route, count(*), avg(latency_ms), max(latency_ms)
FROM requests
WHERE latency_ms > 100
GROUP BY route, TUMBLE(ts, INTERVAL '1' MINUTE);
```

- Aggregates: `count`, `sum`, `min`, `max`, `avg`. Each is an accumulator with
  `add`, `merge` and `serialize`. Requiring `merge` now keeps cross-shard queries
  possible later.
- Transforms: SQL scalar expressions (arithmetic, comparison, string functions,
  `CASE`). Transforms must be pure.
- Time: event time. A shard's watermark is the highest event time seen minus the
  stream's allowed lateness. It is derived from the data alone, so replay
  reproduces exactly the same windows.
- Late events: events later than the allowed lateness are counted and dropped.
- Parser: a small hand-written parser for this subset (see ADR 0001).
- Results: written keyed by `(view, window, group)`, so re-emitting after a
  recovery overwrites and does not duplicate.

## 9. Balancer

- Load reports: every 10s each node writes one per shard: events/s, bytes/s,
  CPU-seconds/s, state bytes and upload lag, each smoothed.
- Imbalance check: the controller computes each node's load relative to its
  weight. If any node is outside the tolerance (15%), it picks the hottest
  movable shards on the most loaded node and writes overrides to the least loaded
  allowed node.
- Limits: the rules, the per-minute move cap and the per-shard cooldown. A move
  must also improve the imbalance by a minimum margin, so shards do not bounce.
- Scaling signal: it publishes `desired_nodes`, computed from total load against
  a target utilisation, for an external autoscaler.
- Observability: all of this is also exposed as Prometheus metrics.

### Joining and leaving

Nodes do not self-register. A new daemon publishes a lease; an operator or
autoscaler then adds it to the ring with `ctl node add`, after which placement
moves about `1/(n+1)` of the shards to it through the normal handover path.
Removal is `ctl node drain` followed by `ctl node remove`; the remove step
refuses while the node still owns manifests or while rules/pins reference it.

## 10. Failure behaviour

| Event | What happens |
|-------|--------------|
| Node crashes | Lease goes stale in 10s; controller removes it; new owners seal its WAL, load snapshots and replay at most the replay budget |
| Node is slow, declared dead, then wakes up | Its next upload hits the seal or its manifest write fails; it stops and restarts as a new incarnation |
| Controller crashes | Another node takes the controller lease; shard serving is unaffected meanwhile |
| Object store unavailable | Upload-ack streams stop acknowledging and return 503 once a bounded buffer fills; fsync-ack streams continue until local disk limits |
| Client retries a batch | Deduplicated by event ID within a per-shard window; events without IDs are at-least-once |
| Bad rule pushed | Validation rejects it; otherwise roll back from ring-history |

## 11. Repository layout

Each crate maps to one issue group and depends only on the interfaces defined in
issue #1.

```
crates/
  core/       contracts: ids, clock, ring document, rules, object store
  manifest/   shard manifests, epochs, seals and writer fencing
  placement/  rules/  objstore/  coord/  wal/  snapshot/  shard/
  plan/  sql/  ingest/  balancer/  metrics/  sim/  bench/
bin/
  aggbalancerd/  aggbalancerctl/
```

## 12. Tests

- Property tests: placement, rules, accumulators (`merge` is associative and
  commutative), and round trips of the WAL and snapshot formats.
- Simulation harness: many nodes in one process on a fake clock and an in-memory
  object store that injects delays, failures and lost responses. Runs are seeded
  and reproducible. It checks four invariants after every step:
  - No acknowledged event is missing from the state.
  - No shard has two writers whose writes were both accepted.
  - Recovered state equals a clean replay.
  - Replay never exceeds the budget.
- Integration: against MinIO in CI.
- Benchmarks: the scaffolding and three baseline numbers ship in v0 (placement
  recompute, WAL throughput, recovery time against log size). Targets come
  later.
