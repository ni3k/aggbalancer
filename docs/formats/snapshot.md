# Snapshot format

A snapshot is the aggregation state of one shard at a log position. It is
zstd-compressed and committed by compare-and-swap on the shard manifest; the blob
itself is written first and becomes visible only when the manifest points at it.

Key: `shards/<shard>/snap/<epoch>-<n>`.

```
[8]  magic "AGGSNP1"
[u16] version = 1
[u16] flags = 0
[u32] shard
[u64] epoch
[u64] covered_seq          # last log sequence included
[u64] watermark_ms         # highest event time seen minus allowed lateness
[u32] view_count
View * view_count:
  [u16] name_len, name bytes
  [u32] group_count
  Group * group_count:
    [u32] key_len, key bytes
    [u32] window_start_ms
    [u32] accumulator_count
    Accumulator * accumulator_count:
      [u16] name_len, name bytes
      [u8]  kind            # 1=count 2=sum 3=min 4=max 5=avg
      [u32] state_len, state bytes   # format defined by the accumulator
[u32] crc32c of all preceding bytes
```

Rules:

- Views, groups and accumulators are sorted by key so encoding is deterministic;
  two nodes snapshotting the same state produce identical bytes.
- `covered_seq` is the highest sequence for this shard that is fully applied.
  Recovery replays strictly after it.
- A snapshot is valid only if its CRC matches and its `(shard, epoch)` matches the
  manifest.
- Old snapshots are deleted after the next one commits. Any snapshot not
  referenced by a manifest is garbage.

## Recovery

1. Read `shards/<shard>/manifest`.
2. If it has a snapshot, fetch and validate it.
3. If the previous owner died, seal its WAL at the next sequence.
4. Replay only blocks after `covered_seq` for this shard.
5. Claim the shard by compare-and-swap, raising `epoch`.

## Replay budget

A snapshot is triggered when the shard's log since the last snapshot exceeds
64 MB or 60 seconds, and only if the shard changed. Both limits are configurable.
They bound the work a takeover must do; the simulation harness asserts replay
never exceeds the budget.
