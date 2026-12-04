# Snapshot format

A snapshot is the aggregation state of one shard at a log position. It is
zstd-compressed and committed by compare-and-swap on the shard manifest; the blob
itself is written first and becomes visible only when the manifest points at it.

Key: `shards/<shard>/snap/<epoch>-<n>`.

```
[8]  magic "AGGSNP1\0"        # 7-byte string NUL-padded to 8 bytes
[u16] version = 1
[u16] flags = 0
[u32] shard
[u64] epoch                  # owner epoch at capture time
[u64] covered_seq            # last log sequence included
[i64] watermark_ms           # highest event time seen minus allowed lateness
[u32] uncompressed state length
[u32] CRC32C of the uncompressed state
[..] zstd(Engine::snapshot_state() bytes)
```

The state payload is the plan engine's canonical snapshot: sorted windows,
groups and accumulators, so two nodes capturing the same state produce identical
bytes. The container is versioned independently of the engine state.

Rules:

- CRC32C covers the **uncompressed** state bytes, not the container header.
- `epoch` is the owner epoch at capture. A successful `commit_snapshot` raises the
  manifest epoch by one, so `snapshot.epoch` normally differs from the post-commit
  manifest epoch. Validate `blob key epoch == snapshot.epoch` and
  `pointer.covered_seq == snapshot.covered_seq` instead.
- `covered_offset` is not stored in the container; it lives only in
  `SnapshotPointer` in the manifest.
- A snapshot is valid only if its CRC matches, its magic/version are known, and
  `(shard, epoch)` match the blob key.
- Old snapshots are deleted after the next one commits. Any snapshot not
  referenced by a manifest is garbage.

## Recovery

1. Read `shards/<shard>/manifest`.
2. If it has a snapshot pointer, fetch and validate the blob.
3. If the previous owner died, seal its WAL at the next sequence.
4. Replay only WAL blocks after `covered_seq` for this shard.
5. Claim the shard by compare-and-swap, raising `epoch`.

Recover before claiming: the WAL keys are scoped to the current owner and
incarnation, so claiming first would hide the previous owner's log. Calling
`takeover` after recovery is harmless because sealing is idempotent.

## Replay budget

A snapshot is triggered when the shard's log since the last snapshot exceeds
64 MB or 60 seconds, and only if the shard changed. Both limits are configurable.
They bound the work a takeover must do; the simulation harness asserts replay
never exceeds the budget. Recovery also enforces explicit record/byte budgets
and fails with `BudgetExceeded` rather than replaying without bound.
