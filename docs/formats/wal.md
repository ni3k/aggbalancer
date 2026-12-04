# WAL formats

Two formats share one record encoding:

- **Local WAL** — append-only files on a node's disk.
- **Uploaded WAL objects** — one object per node per flush, holding blocks for
  all shards that node owns.

All integers are little-endian. Times are milliseconds since the Unix epoch.

## Record

```
u32  record_len      # bytes after this field, including alignment padding
u32  shard
u64  seq             # per-incarnation, strictly increasing
i64  event_time_ms
u8   flags           # bit 0: event_id present
[u16 event_id_len, event_id bytes]   # only when bit 0 is set
u32  payload_len
     payload bytes
     zero padding so the body (the bytes after record_len) is 8-byte aligned
```

`record_len` counts every byte after itself, **including the trailing zero
padding**; the padding is ignored when decoding. In the local WAL,
`frame_len == record_len` and the CRC is computed over the padded body. A record
whose CRC does not match is treated as the end of the readable log.

## Local WAL

One active file per node, `wal-<incarnation>.log`:

```
[8]  magic "AGGLWAL1"
[u16] version = 1
[u16] flags = 0
[u32] reserved = 0
then records, each prefixed by:
  [u32] frame_len
  [u32] crc32c of the frame body
  frame body = one Record
```

- Group commit: one `fsync` per batch after appending all records.
- Reopen: scan from the start, stop at the first short frame or CRC mismatch,
  truncate there. That tail was never acknowledged under `fsync` ack and is
  re-ingested under `upload` ack.
- `seq` is allocated by the local WAL and never reused within an incarnation.

## Uploaded WAL object

Key: `wal/<node>/<incarnation>/<seq:020>` where `seq` is the first sequence
number in the object. Written with `put_if_absent`.

```
Header (16 bytes)
  [8]  magic "AGGBWAL1"
  [u16] version = 1
  [u16] flags = 0
  [u32] block_count

Block * N
  [u32] block_len          # compressed length
  [u32] crc32c             # over the compressed bytes
  [block_len] zstd(payload)

Footer
  entry * N (each 36 bytes)
    [u64] block_offset
    [u32] compressed_len
    [u32] shard
    [u64] seq_min
    [u64] seq_max
    [u32] record_count
  [u32] footer_crc32c      # over the entries
  [u32] footer_len         # bytes of entries

Trailer (16 bytes)
  [u64] footer_offset
  [8]  magic "AGGBWAL1"
```

### Blocks

A block contains records for exactly one shard, sorted by `seq`, and targets
about 256 KiB uncompressed. Each block is compressed independently so a recovering
node can fetch only the blocks for its shard.

### Reading one shard

1. Read the last 16 bytes; validate the trailer magic.
2. Range-read the footer using `footer_offset` and `footer_len`.
3. Validate `footer_crc32c`; select entries whose `shard` matches.
4. Range-read each selected block, verify `crc32c`, decompress, decode records.

### Sealing

Before replaying a dead node's log, the new owner writes two objects with
`put_if_absent`:

- `wal/<node>/<incarnation>/<next_seq:020>.seal` — a zero-byte marker used to
  discover the seal;
- `wal/<node>/<incarnation>/<next_seq:020>` — a valid empty WAL object (header,
  empty footer and trailer) at the exact key a zombie uploader would use.

The second object is the sequence barrier: a zombie's `put_if_absent` at
`next_seq` fails, it knows it is fenced, and it acknowledges nothing further. An
existing seal is success (idempotent). Readers skip `.seal` markers; the empty
barrier opens normally and yields zero records.

### Compaction

A WAL object may be deleted once every shard with a record in it has a manifest
snapshot whose covered position is at or beyond that record's sequence.
