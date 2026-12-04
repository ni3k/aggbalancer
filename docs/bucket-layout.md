# Bucket layout

One bucket per cluster. Keys are flat; the slashes are only for readability.
Every object is written with `put_if_absent` or `put_if_match` unless noted.

```
cluster/ring
cluster/ring-history/<version>
cluster/controller
nodes/<node>/lease
nodes/<node>/load
wal/<node>/<incarnation>/<seq>
wal/<node>/<incarnation>/<seq>.seal
shards/<shard>/manifest
shards/<shard>/snap/<epoch>-<n>
results/<view>/<shard>/<window>
```

## `cluster/ring`

The ring document (see [`ring-document.md`](formats/ring-document.md)). Updates
are compare-and-swap on its etag; the new `version` must be exactly the old
version plus one. The winner also writes `cluster/ring-history/<old-version>` for
audit and rollback.

## `cluster/controller`

The controller lease. Same shape as a node lease. Any node may try to acquire it
with `put_if_absent`; an incumbent rewrites it with `put_if_match` only while its
monotonic clock says it is not stale.

## `nodes/<node>/lease`

```json
{
  "node": "n3",
  "address": "10.0.0.13:8080",
  "incarnation": 7,
  "counter": 1042,
  "written_at_ms": 1764540000000
}
```

Rewritten every 3s with `counter + 1`. `written_at_ms` is informational; staleness
is decided from the observer's own monotonic clock and changes in `counter`.

## `nodes/<node>/load`

Unconditional replaceable object, one per node, written every 10s:

```json
{
  "node": "n3",
  "incarnation": 7,
  "window_ms": 10000,
  "shards": {
    "17": {"events_per_s": 1200.0, "bytes_per_s": 90000.0,
           "cpu_s_per_s": 0.02, "state_bytes": 1048576, "upload_lag_ms": 40}
  }
}
```

## `wal/<node>/<incarnation>/<seq>`

Uploaded log object. `seq` is a zero-padded 20-digit decimal so lexical order is
numeric order. Written with `put_if_absent`: a collision means the writer is
fenced. Format: [`wal-object.md`](formats/wal-object.md).

`<seq>.seal` is a zero-byte marker written with `put_if_absent` by a new owner
before replaying a dead node's log. The same seal also writes a valid empty WAL
object at the exact upload key `wal/<node>/<incarnation>/<seq>`, which is the
sequence barrier: a zombie's next upload collides with it and is fenced.

## `shards/<shard>/manifest`

One small JSON object per shard:

```json
{
  "shard": 17,
  "epoch": 42,
  "owner": "n3",
  "incarnation": 7,
  "state": "owned",
  "snapshot": {"key": "shards/17/snap/42-9", "covered_seq": 881, "covered_offset": 1048576},
  "released_at_ms": null
}
```

`state` is `owned`, `released` or `sealed`. Claims, releases and snapshot commits
are compare-and-swap on the manifest etag and must raise `epoch`.

## `shards/<shard>/snap/<epoch>-<n>`

Snapshot blob. Format: [`snapshot.md`](formats/snapshot.md). A snapshot is only
visible once the manifest points at it; an unreferenced snapshot is garbage.

## `results/<view>/<shard>/<window>`

Closed-window results. The body is keyed by group, so a recovery that re-emits a
window overwrites instead of duplicating. `window` is the window start in
milliseconds, zero-padded for lexical ordering.

## Why this layout

- One upload per node per flush, not one per shard: object-store request volume
  would otherwise multiply by the number of shards.
- Leases and manifests are tiny and hot; snapshots and logs are large and cold.
  Different key prefixes make lifecycle rules and cost accounting simple.
- Every safety-relevant transition is a single conditional write on one key, so
  the object store's compare-and-swap is the only consensus primitive needed.
