//! Integration tests for the uploaded WAL object format, uploader and reader.

use std::sync::{Arc, Mutex};

use aggbalancer_core::{AckMode, Object, ObjectMeta, ObjectStore, PutOutcome, StoreError};
use aggbalancer_objstore::MemoryStore;
use aggbalancer_wal::{
    BLOCK_PREFIX_LEN, FOOTER_ENTRY_LEN, OBJECT_MAGIC, OBJECT_TRAILER_LEN, Record, Uploader,
    UploaderConfig, WalError, WalObjectReader, encode_object, object_key,
};
use async_trait::async_trait;

const KEY: &str = "wal/n1/7/00000000000000000000";

fn record(shard: u32, seq: u64, payload_len: usize) -> Record {
    Record {
        shard,
        seq,
        event_time_ms: 1_700_000_000_000 + seq as i64,
        event_id: if seq.is_multiple_of(3) {
            Some(format!("event-{seq}").into_bytes())
        } else {
            None
        },
        payload: (0..payload_len)
            .map(|i| (seq as u8).wrapping_add(i as u8))
            .collect(),
    }
}

/// Deterministic pseudo-random generator, so failures are reproducible.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(if seed == 0 {
            0x9e37_79b9_7f4a_7c15
        } else {
            seed
        })
    }

    fn next(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }
}

/// A `MemoryStore` wrapper that records every `get_range` call.
#[derive(Clone, Default)]
struct Recorder {
    inner: MemoryStore,
    ranges: Arc<Mutex<Vec<(String, u64, u64)>>>,
}

impl Recorder {
    fn new() -> Self {
        Self::default()
    }

    fn take_ranges(&self) -> Vec<(String, u64, u64)> {
        std::mem::take(&mut *self.ranges.lock().expect("range log lock"))
    }
}

#[async_trait]
impl ObjectStore for Recorder {
    async fn get(&self, key: &str) -> Result<Option<Object>, StoreError> {
        self.inner.get(key).await
    }

    async fn get_range(
        &self,
        key: &str,
        start: u64,
        end: u64,
    ) -> Result<Option<Vec<u8>>, StoreError> {
        self.ranges
            .lock()
            .expect("range log lock")
            .push((key.to_owned(), start, end));
        self.inner.get_range(key, start, end).await
    }

    async fn put_if_absent(&self, key: &str, data: Vec<u8>) -> Result<PutOutcome, StoreError> {
        self.inner.put_if_absent(key, data).await
    }

    async fn put_if_match(
        &self,
        key: &str,
        data: Vec<u8>,
        etag: &str,
    ) -> Result<PutOutcome, StoreError> {
        self.inner.put_if_match(key, data, etag).await
    }

    async fn put(&self, key: &str, data: Vec<u8>) -> Result<ObjectMeta, StoreError> {
        self.inner.put(key, data).await
    }

    async fn list(&self, prefix: &str) -> Result<Vec<ObjectMeta>, StoreError> {
        self.inner.list(prefix).await
    }

    async fn delete(&self, key: &str) -> Result<(), StoreError> {
        self.inner.delete(key).await
    }
}

fn layout(bytes: &[u8]) -> (usize, Vec<aggbalancer_wal::FooterEntry>) {
    let trailer_start = bytes.len() - OBJECT_TRAILER_LEN as usize;
    let footer_offset =
        u64::from_le_bytes(bytes[trailer_start..trailer_start + 8].try_into().unwrap()) as usize;
    let footer_len =
        u32::from_le_bytes(bytes[trailer_start - 4..trailer_start].try_into().unwrap()) as usize;
    let entries = bytes[footer_offset..footer_offset + footer_len]
        .as_chunks::<{ FOOTER_ENTRY_LEN as usize }>()
        .0
        .iter()
        .map(|chunk| aggbalancer_wal::FooterEntry::decode(chunk).unwrap())
        .collect();
    (footer_offset, entries)
}

async fn store_object(store: &dyn ObjectStore, key: &str, bytes: &[u8]) {
    store.put(key, bytes.to_vec()).await.unwrap();
}

#[tokio::test]
async fn round_trips_arbitrary_batches_across_several_shards() {
    let store = Arc::new(MemoryStore::new());
    let config = UploaderConfig::new()
        .with_target_block_bytes(160)
        .with_max_object_bytes(2_500)
        .with_max_buffered_bytes(1_000_000);
    let mut uploader = Uploader::new(store.clone(), "n1", 7u64, config);

    let mut rng = Rng::new(0xfeed_face_cafe_beef);
    let mut expected = Vec::new();
    let mut seq = 0u64;

    for batch_index in 0..40 {
        let batch_len = 5 + (rng.next() % 15) as usize;
        let mut batch = Vec::with_capacity(batch_len);
        for _ in 0..batch_len {
            let shard = (rng.next() % 6) as u32;
            let payload_len = (rng.next() % 180) as usize;
            batch.push(record(shard, seq, payload_len));
            seq += 1;
        }
        expected.extend(batch.iter().cloned());
        uploader.submit(&batch, AckMode::Fsync).await.unwrap();

        if batch_index % 9 == 0 {
            uploader.maybe_flush(batch_index as u64).await.unwrap();
        }
    }
    let uploaded_before_final = uploaded_so_far(&store).await;
    let final_flush = uploader.flush().await.unwrap();
    assert_eq!(
        uploaded_before_final + final_flush.records_uploaded,
        expected.len()
    );

    for shard in 0..6u32 {
        let mut all = Vec::new();
        for meta in store.list("wal/").await.unwrap() {
            let reader = WalObjectReader::open(store.clone(), meta.key.clone())
                .await
                .unwrap();
            all.extend(reader.read_shard(shard, 0).await.unwrap());
        }
        let want: Vec<Record> = expected
            .iter()
            .filter(|record| record.shard == shard)
            .cloned()
            .collect();
        // Objects were flushed in global sequence order, so concatenation is
        // already ordered; sort defensively to make the assertion about order.
        all.sort_by_key(|record| record.seq);
        assert_eq!(all, want, "shard {shard} round trip");

        // `from_seq` is inclusive and only drops earlier records.
        let threshold = 100 + u64::from(shard) * 7;
        let mut suffix = Vec::new();
        for meta in store.list("wal/").await.unwrap() {
            let reader = WalObjectReader::open(store.clone(), meta.key.clone())
                .await
                .unwrap();
            suffix.extend(reader.read_shard(shard, threshold).await.unwrap());
        }
        suffix.sort_by_key(|record| record.seq);
        let want_suffix: Vec<Record> = want
            .into_iter()
            .filter(|record| record.seq >= threshold)
            .collect();
        assert_eq!(suffix, want_suffix, "shard {shard} from_seq {threshold}");
    }
}

async fn uploaded_so_far(store: &Arc<MemoryStore>) -> usize {
    let mut records = 0;
    for meta in store.list("wal/").await.unwrap() {
        let reader = WalObjectReader::open(store.clone(), meta.key)
            .await
            .unwrap();
        for entry in reader.entries() {
            records += entry.record_count as usize;
        }
    }
    records
}

#[tokio::test]
async fn identical_input_produces_byte_identical_objects() {
    let records: Vec<Record> = (0..80u64)
        .map(|seq| record((seq % 4) as u32, seq, (seq as usize * 13) % 120))
        .collect();

    let first = encode_object(&records, 192).unwrap();
    let second = encode_object(&records, 192).unwrap();
    assert_eq!(first, second);

    let a = Arc::new(MemoryStore::new());
    let b = Arc::new(MemoryStore::new());
    let config = UploaderConfig::new()
        .with_target_block_bytes(192)
        .with_max_object_bytes(100_000);
    let mut uploader_a = Uploader::new(a.clone(), "n1", 7u64, config.clone());
    let mut uploader_b = Uploader::new(b.clone(), "n1", 7u64, config);

    uploader_a.submit(&records, AckMode::Fsync).await.unwrap();
    uploader_b.submit(&records, AckMode::Fsync).await.unwrap();
    uploader_a.flush().await.unwrap();
    uploader_b.flush().await.unwrap();

    let list_a = a.list("wal/").await.unwrap();
    let list_b = b.list("wal/").await.unwrap();
    assert_eq!(
        list_a.iter().map(|meta| &meta.key).collect::<Vec<_>>(),
        list_b.iter().map(|meta| &meta.key).collect::<Vec<_>>()
    );
    for meta in list_a {
        let object_a = a.get(&meta.key).await.unwrap().unwrap();
        let object_b = b.get(&meta.key).await.unwrap().unwrap();
        assert_eq!(object_a.data, object_b.data, "key {}", meta.key);
    }
}

#[tokio::test]
async fn reader_touches_only_the_requested_shards_blocks() {
    let recorder = Arc::new(Recorder::new());
    let records: Vec<Record> = (0..90u64)
        .map(|seq| record((seq % 3) as u32, seq, 70))
        .collect();
    let bytes = encode_object(&records, 180).unwrap();
    store_object(recorder.as_ref(), KEY, &bytes).await;

    let reader = WalObjectReader::open(recorder.clone(), KEY).await.unwrap();
    // `open` is allowed to read the trailer and footer; ignore those.
    recorder.take_ranges();

    let got = reader.read_shard(1, 0).await.unwrap();
    let want: Vec<Record> = records
        .iter()
        .filter(|record| record.shard == 1)
        .cloned()
        .collect();
    assert_eq!(got, want);

    let mut expected_ranges = Vec::new();
    for entry in reader.entries().iter().filter(|entry| entry.shard == 1) {
        expected_ranges.push((
            KEY.to_owned(),
            entry.block_offset,
            entry.block_offset + BLOCK_PREFIX_LEN + u64::from(entry.compressed_len),
        ));
    }
    expected_ranges.sort_by_key(|(_, start, _)| *start);

    let actual = recorder.take_ranges();
    assert_eq!(actual, expected_ranges);
    assert!(!actual.is_empty());
}

#[tokio::test]
async fn fenced_upload_is_reported_and_records_remain_buffered() {
    let store = Arc::new(MemoryStore::new());
    let records = vec![record(1, 5, 10), record(2, 6, 10), record(1, 7, 10)];
    let key = object_key("n1", 7, 5);
    store.put(&key, b"already here".to_vec()).await.unwrap();

    let mut uploader = Uploader::new(store.clone(), "n1", 7u64, UploaderConfig::default());
    let error = uploader
        .submit(&records, AckMode::Upload)
        .await
        .unwrap_err();
    match error {
        WalError::Fenced { key: fenced_key } => assert_eq!(fenced_key, key),
        other => panic!("expected Fenced, got {other:?}"),
    }

    // The colliding object was not overwritten and the records were not lost.
    assert_eq!(
        store.get(&key).await.unwrap().unwrap().data,
        b"already here"
    );
    assert_eq!(uploader.buffered_record_count(), records.len());
    assert_eq!(uploader.buffered_bytes(), {
        records
            .iter()
            .map(|record| aggbalancer_wal::encoded_len(record).unwrap())
            .sum::<usize>()
    });
    let mut pending: Vec<u64> = uploader
        .pending_records()
        .iter()
        .map(|record| record.seq)
        .collect();
    pending.sort_unstable();
    assert_eq!(pending, vec![5, 6, 7]);
    assert_eq!(store.list("wal/").await.unwrap().len(), 1);
}

#[tokio::test]
async fn footer_trailer_and_block_corruption_are_detected() {
    let records: Vec<Record> = (0..24u64)
        .map(|seq| record((seq % 2) as u32, seq, 50))
        .collect();
    let good = encode_object(&records, 128).unwrap();
    let (footer_offset, entries) = layout(&good);
    assert!(entries.len() > 1);

    // Trailer magic.
    let mut bad = good.clone();
    let last = bad.len() - 1;
    bad[last] ^= 0xff;
    assert_corrupt_open(&bad).await;

    // Footer entry bytes, covered by footer_crc32c.
    let mut bad = good.clone();
    bad[footer_offset] ^= 0x01;
    assert_corrupt_open(&bad).await;

    // The footer CRC field itself.
    let mut bad = good.clone();
    let footer_crc_at = good.len() - OBJECT_TRAILER_LEN as usize - 8;
    bad[footer_crc_at] ^= 0x80;
    assert_corrupt_open(&bad).await;

    // Block compressed bytes, covered by the per-block CRC.
    let first_block_offset = entries[0].block_offset as usize;
    let mut bad = good.clone();
    bad[first_block_offset + BLOCK_PREFIX_LEN as usize] ^= 0x40;
    assert_corrupt_read(&bad, entries[0].shard).await;

    // The stored block CRC itself.
    let mut bad = good.clone();
    bad[first_block_offset + 4] ^= 0x20;
    assert_corrupt_read(&bad, entries[0].shard).await;

    // A truncated object cannot be opened.
    assert_corrupt_open(&good[..good.len() / 2]).await;
}

async fn assert_corrupt_open(bytes: &[u8]) {
    let store = Arc::new(MemoryStore::new());
    store.put(KEY, bytes.to_vec()).await.unwrap();
    match WalObjectReader::open(store, KEY).await {
        Err(WalError::CorruptObject(_)) => {}
        other => panic!("expected CorruptObject from open, got {other:?}"),
    }
}

async fn assert_corrupt_read(bytes: &[u8], shard: u32) {
    let store = Arc::new(MemoryStore::new());
    store.put(KEY, bytes.to_vec()).await.unwrap();
    let reader = WalObjectReader::open(store, KEY).await.unwrap();
    match reader.read_shard(shard, 0).await {
        Err(WalError::CorruptObject(_)) => {}
        other => panic!("expected CorruptObject from read_shard, got {other:?}"),
    }
}

#[tokio::test]
async fn ack_modes_have_the_documented_visibility() {
    let store = Arc::new(MemoryStore::new());
    let config = UploaderConfig::new().with_flush_interval_ms(250);
    let mut uploader = Uploader::new(store.clone(), "n1", 7u64, config);

    let fsync_batch = vec![record(1, 0, 10)];
    let outcome = uploader.submit(&fsync_batch, AckMode::Fsync).await.unwrap();
    assert_eq!(outcome.queued_records, 1);
    assert!(outcome.objects.is_empty());
    assert!(store.list("wal/").await.unwrap().is_empty());

    // Nothing is uploaded until a flush.
    assert!(uploader.maybe_flush(0).await.unwrap().is_empty());
    assert!(store.list("wal/").await.unwrap().is_empty());

    let upload_batch = vec![record(1, 1, 10)];
    let outcome = uploader
        .submit(&upload_batch, AckMode::Upload)
        .await
        .unwrap();
    assert_eq!(outcome.queued_records, 1);
    assert_eq!(outcome.records_uploaded(), 2); // includes the queued Fsync record
    assert_eq!(store.list("wal/").await.unwrap().len(), 1);

    let reader = WalObjectReader::open(
        store.clone(),
        store.list("wal/").await.unwrap()[0].key.clone(),
    )
    .await
    .unwrap();
    let records = reader.read_shard(1, 0).await.unwrap();
    assert_eq!(records, vec![record(1, 0, 10), record(1, 1, 10)]);
}

#[tokio::test]
async fn maybe_flush_honours_time_and_size() {
    // Time: interval is 250ms from the last clock value seen.
    let store = Arc::new(MemoryStore::new());
    let mut uploader = Uploader::new(
        store.clone(),
        "n1",
        7u64,
        UploaderConfig::new().with_flush_interval_ms(250),
    );
    uploader
        .submit(&[record(1, 0, 5)], AckMode::Fsync)
        .await
        .unwrap();
    assert!(uploader.maybe_flush(0).await.unwrap().is_empty());
    assert!(uploader.maybe_flush(249).await.unwrap().is_empty());
    assert!(store.list("wal/").await.unwrap().is_empty());
    assert_eq!(uploader.maybe_flush(250).await.unwrap().records_uploaded, 1);
    assert_eq!(store.list("wal/").await.unwrap().len(), 1);

    // Size: a single record already above max_object_bytes triggers a flush
    // without waiting for the timer. It is not split or dropped.
    let store = Arc::new(MemoryStore::new());
    let mut uploader = Uploader::new(
        store.clone(),
        "n1",
        7u64,
        UploaderConfig::new()
            .with_max_object_bytes(64)
            .with_max_buffered_bytes(1_000_000)
            .with_flush_interval_ms(10_000),
    );
    let big = record(4, 0, 200);
    uploader
        .submit(std::slice::from_ref(&big), AckMode::Fsync)
        .await
        .unwrap();
    assert_eq!(uploader.maybe_flush(0).await.unwrap().records_uploaded, 1);
    let reader = WalObjectReader::open(
        store.clone(),
        store.list("wal/").await.unwrap()[0].key.clone(),
    )
    .await
    .unwrap();
    assert_eq!(reader.read_shard(4, 0).await.unwrap(), vec![big]);
}

#[tokio::test]
async fn backpressure_is_returned_before_anything_is_dropped() {
    let store = Arc::new(MemoryStore::new());
    let config = UploaderConfig::new().with_max_buffered_bytes(200);
    let mut uploader = Uploader::new(store.clone(), "n1", 7u64, config);

    // One record with no event id and an empty payload encodes to 32 bytes.
    let make = |seq: u64| Record::new(1, 0, b"").with_seq(seq);
    let first: Vec<Record> = (0..6).map(make).collect();
    uploader.submit(&first, AckMode::Fsync).await.unwrap();
    assert_eq!(uploader.buffered_bytes(), 192);
    assert_eq!(uploader.buffered_record_count(), 6);

    let extra = make(6); // another 32 bytes would make 224
    let error = uploader
        .submit(std::slice::from_ref(&extra), AckMode::Fsync)
        .await
        .unwrap_err();
    match error {
        WalError::Backpressure {
            buffered,
            incoming,
            max,
        } => {
            assert_eq!(buffered, 192);
            assert_eq!(incoming, 32);
            assert_eq!(max, 200);
        }
        other => panic!("expected Backpressure, got {other:?}"),
    }

    // Nothing was dropped and nothing was uploaded behind the caller's back.
    assert_eq!(uploader.buffered_record_count(), 6);
    assert_eq!(uploader.buffered_bytes(), 192);
    assert!(store.list("wal/").await.unwrap().is_empty());

    // Draining makes room; the previously rejected batch is still a distinct
    // batch that can be submitted afterwards.
    assert_eq!(uploader.flush().await.unwrap().records_uploaded, 6);
    uploader
        .submit(std::slice::from_ref(&extra), AckMode::Fsync)
        .await
        .unwrap();
    assert_eq!(uploader.flush().await.unwrap().records_uploaded, 1);

    let mut seen = Vec::new();
    for meta in store.list("wal/").await.unwrap() {
        let reader = WalObjectReader::open(store.clone(), meta.key)
            .await
            .unwrap();
        seen.extend(reader.read_shard(1, 0).await.unwrap());
    }
    seen.sort_by_key(|record| record.seq);
    let mut expected = first;
    expected.push(extra);
    assert_eq!(seen, expected);
}

#[tokio::test]
async fn empty_input_and_single_huge_record_behave_sensibly() {
    // A valid empty object: zero blocks, zero-length footer.
    let empty = encode_object(&[], 256).unwrap();
    assert_eq!(&empty[0..8], &OBJECT_MAGIC);
    let store = Arc::new(MemoryStore::new());
    store.put(KEY, empty).await.unwrap();
    let reader = WalObjectReader::open(store.clone(), KEY).await.unwrap();
    assert!(reader.entries().is_empty());
    assert!(reader.read_shard(0, 0).await.unwrap().is_empty());

    // Empty submit does not create an object.
    let mut uploader = Uploader::new(store.clone(), "n1", 7u64, UploaderConfig::default());
    let outcome = uploader.submit(&[], AckMode::Upload).await.unwrap();
    assert_eq!(outcome.queued_records, 0);
    assert!(outcome.objects.is_empty());
    assert!(uploader.maybe_flush(10_000).await.unwrap().is_empty());

    // A record much larger than the block target still gets one block, and a
    // record larger than max_object_bytes is written alone rather than lost.
    let huge = record(9, 0, 1_000_000);
    let bytes = encode_object(std::slice::from_ref(&huge), 64).unwrap();
    let (_footer_offset, entries) = layout(&bytes);
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].record_count, 1);

    let huge_store = Arc::new(MemoryStore::new());
    huge_store.put(KEY, bytes).await.unwrap();
    let reader = WalObjectReader::open(huge_store.clone(), KEY)
        .await
        .unwrap();
    assert_eq!(reader.read_shard(9, 0).await.unwrap(), vec![huge.clone()]);

    let upload_store = Arc::new(MemoryStore::new());
    let mut uploader = Uploader::new(
        upload_store,
        "n1",
        7u64,
        UploaderConfig::new()
            .with_target_block_bytes(64)
            .with_max_object_bytes(1_024)
            .with_max_buffered_bytes(4_000_000),
    );
    let outcome = uploader
        .submit(std::slice::from_ref(&huge), AckMode::Upload)
        .await
        .unwrap();
    assert_eq!(outcome.records_uploaded(), 1);
    assert_eq!(uploader.pending_records().len(), 0);
}

#[tokio::test]
async fn constructors_also_accept_borrowed_cloneable_stores() {
    // `MemoryStore` is cloneable and shares its state, so a borrowed store is
    // just as useful as an `Arc` in tests and small embedding scenarios.
    let store = MemoryStore::new();
    let mut uploader = Uploader::new(&store, "n1", 7u64, UploaderConfig::default());
    uploader
        .submit(&[record(3, 0, 4)], AckMode::Upload)
        .await
        .unwrap();

    let key = store.list("wal/").await.unwrap()[0].key.clone();
    let reader = WalObjectReader::open(&store, key).await.unwrap();
    assert_eq!(
        reader.read_shard(3, 0).await.unwrap(),
        vec![record(3, 0, 4)]
    );
}

#[test]
fn object_keys_are_zero_padded_first_sequence() {
    assert_eq!(
        object_key("node-1", 7, 42),
        "wal/node-1/7/00000000000000000042"
    );
    assert_eq!(
        object_key("node-1", 7, u64::MAX),
        "wal/node-1/7/18446744073709551615"
    );
}
