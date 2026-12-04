//! Integration tests for compaction and garbage collection (issue #11).

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use aggbalancer_core::object_store::StoreResult;
use aggbalancer_core::{Incarnation, NodeId, Object, ObjectMeta, ObjectStore, PutOutcome, ShardId};
use aggbalancer_objstore::MemoryStore;
use aggbalancer_shard::{
    Manifest, ManifestStore, SnapshotPointer, encode_manifest, manifest_key, seal_key,
};
use aggbalancer_snapshot::{
    Gc, GcConfig, SnapshotError, SnapshotForcer, WAL_PREFIX, blob_key, commit_snapshot,
};
use aggbalancer_wal::{Record, encode_object, object_key};
use async_trait::async_trait;

fn record(shard: ShardId, seq: u64) -> Record {
    Record {
        shard,
        seq,
        event_time_ms: seq as i64,
        event_id: None,
        payload: format!("payload-{shard}-{seq}").into_bytes(),
    }
}

async fn claim(store: &MemoryStore, shard: ShardId, node: &str, incarnation: u64) -> Manifest {
    ManifestStore::new(store.clone())
        .claim(shard, node, incarnation)
        .await
        .expect("claim")
}

async fn commit_pointer(
    store: &MemoryStore,
    shard: ShardId,
    node: &str,
    incarnation: u64,
    expected_epoch: u64,
    key: String,
    covered_seq: u64,
) -> Manifest {
    commit_snapshot(
        &ManifestStore::new(store.clone()),
        shard,
        node,
        incarnation,
        expected_epoch,
        SnapshotPointer {
            key,
            covered_seq,
            covered_offset: 0,
        },
    )
    .await
    .expect("commit snapshot pointer")
}

async fn put_wal(store: &MemoryStore, node: &str, incarnation: u64, records: &[Record]) -> String {
    let first = records
        .iter()
        .map(|record| record.seq)
        .min()
        .expect("records");
    let key = object_key(node, incarnation, first);
    let bytes = encode_object(records, 1024).expect("encode WAL object");
    store
        .put_if_absent(&key, bytes)
        .await
        .expect("write WAL object");
    key
}

async fn exists(store: &MemoryStore, key: &str) -> bool {
    store.get(key).await.expect("get").is_some()
}

#[tokio::test]
async fn multi_shard_wal_object_is_deleted_only_when_every_shard_is_covered() {
    let store = MemoryStore::new();
    let shard1 = claim(&store, 1, "n1", 1).await;
    let shard2 = claim(&store, 2, "n1", 1).await;

    let key = put_wal(&store, "n1", 1, &[record(1, 0), record(2, 0)]).await;

    // Cover only shard 1. The object still holds shard 2's record.
    commit_pointer(
        &store,
        1,
        "n1",
        1,
        shard1.epoch,
        blob_key(1, shard1.epoch, 0),
        0,
    )
    .await;

    let gc = Gc::new(store.clone());
    let report = gc.run_all().await.expect("first gc");

    assert!(
        exists(&store, &key).await,
        "partial coverage must retain the object"
    );
    assert_eq!(report.objects_deleted, 0);
    assert!(
        gc.force_needed(2),
        "the uncovered shard is the sole blocker and should be forceable"
    );

    // Advancing shard 2's snapshot makes the same object deletable.
    commit_pointer(
        &store,
        2,
        "n1",
        1,
        shard2.epoch,
        blob_key(2, shard2.epoch, 0),
        0,
    )
    .await;

    let report = gc.run_all().await.expect("second gc");
    assert!(
        !exists(&store, &key).await,
        "fully covered object is deleted"
    );
    assert_eq!(report.objects_deleted, 1);
}

#[tokio::test]
async fn advancing_a_snapshot_unblocks_a_later_gc_run() {
    let store = MemoryStore::new();
    let claimed = claim(&store, 7, "n1", 1).await;
    let records: Vec<Record> = (0..5).map(|seq| record(7, seq)).collect();
    let key = put_wal(&store, "n1", 1, &records).await;

    let first = commit_pointer(
        &store,
        7,
        "n1",
        1,
        claimed.epoch,
        blob_key(7, claimed.epoch, 0),
        2,
    )
    .await;

    let gc = Gc::new(store.clone());
    let report = gc.run_all().await.expect("first gc");
    assert!(exists(&store, &key).await);
    assert_eq!(report.objects_deleted, 0);

    commit_pointer(
        &store,
        7,
        "n1",
        1,
        first.epoch,
        blob_key(7, first.epoch, 1),
        4,
    )
    .await;

    let report = gc.run_all().await.expect("second gc");
    assert!(!exists(&store, &key).await);
    assert_eq!(report.objects_deleted, 1);
}

/// A store that reports a fake, covered manifest on the first armed read and
/// the real, uncovered manifest afterwards.
#[derive(Clone)]
struct RacyManifestStore {
    inner: MemoryStore,
    shard: ShardId,
    lie: Vec<u8>,
    armed: Arc<AtomicBool>,
    reads: Arc<AtomicUsize>,
}

impl RacyManifestStore {
    fn new(inner: MemoryStore, shard: ShardId, lie: Vec<u8>) -> Self {
        Self {
            inner,
            shard,
            lie,
            armed: Arc::new(AtomicBool::new(false)),
            reads: Arc::new(AtomicUsize::new(0)),
        }
    }

    fn arm(&self) {
        self.reads.store(0, Ordering::SeqCst);
        self.armed.store(true, Ordering::SeqCst);
    }
}

#[async_trait]
impl ObjectStore for RacyManifestStore {
    async fn get(&self, key: &str) -> StoreResult<Option<Object>> {
        if self.armed.load(Ordering::SeqCst) && key == manifest_key(self.shard) {
            let read = self.reads.fetch_add(1, Ordering::SeqCst);
            if read == 0 {
                if let Some(mut object) = self.inner.get(key).await? {
                    object.data = self.lie.clone();
                    return Ok(Some(object));
                }
            }
        }
        self.inner.get(key).await
    }

    async fn get_range(&self, key: &str, start: u64, end: u64) -> StoreResult<Option<Vec<u8>>> {
        self.inner.get_range(key, start, end).await
    }

    async fn put_if_absent(&self, key: &str, data: Vec<u8>) -> StoreResult<PutOutcome> {
        self.inner.put_if_absent(key, data).await
    }

    async fn put_if_match(&self, key: &str, data: Vec<u8>, etag: &str) -> StoreResult<PutOutcome> {
        self.inner.put_if_match(key, data, etag).await
    }

    async fn put(&self, key: &str, data: Vec<u8>) -> StoreResult<ObjectMeta> {
        self.inner.put(key, data).await
    }

    async fn list(&self, prefix: &str) -> StoreResult<Vec<ObjectMeta>> {
        self.inner.list(prefix).await
    }

    async fn delete(&self, key: &str) -> StoreResult<()> {
        self.inner.delete(key).await
    }
}

#[tokio::test]
async fn coverage_is_rechecked_between_scan_and_delete() {
    let store = MemoryStore::new();
    let claimed = claim(&store, 3, "n1", 1).await;
    let key = put_wal(&store, "n1", 1, &[record(3, 1)]).await;

    // The real manifest has no snapshot. The lie claims coverage past seq 1.
    let mut lie_manifest = claimed.clone();
    lie_manifest.snapshot = Some(SnapshotPointer {
        key: blob_key(3, claimed.epoch, 0),
        covered_seq: 1,
        covered_offset: 0,
    });
    let lie = encode_manifest(&lie_manifest).expect("encode lie");

    let racy = RacyManifestStore::new(store.clone(), 3, lie);
    racy.arm();

    let report = Gc::new(racy).run_all().await.expect("gc");

    assert!(
        exists(&store, &key).await,
        "fresh manifest read must keep an object whose coverage regressed"
    );
    assert_eq!(report.objects_deleted, 0);
    assert_eq!(report.retained, 1);
}

#[tokio::test]
async fn old_snapshot_is_deleted_only_after_the_new_one_is_committed() {
    let store = MemoryStore::new();
    let claimed = claim(&store, 5, "n1", 1).await;

    let old_key = blob_key(5, claimed.epoch, 0);
    store
        .put(&old_key, b"old-state".to_vec())
        .await
        .expect("old blob");
    let first = commit_pointer(&store, 5, "n1", 1, claimed.epoch, old_key.clone(), 3).await;

    let gc = Gc::new(store.clone());
    let report = gc.run_all().await.expect("before new snapshot");
    assert!(
        exists(&store, &old_key).await,
        "live old snapshot is retained"
    );
    assert_eq!(report.snapshots_deleted, 0);

    let new_key = blob_key(5, first.epoch, 1);
    store
        .put(&new_key, b"new-state".to_vec())
        .await
        .expect("new blob");
    commit_pointer(&store, 5, "n1", 1, first.epoch, new_key.clone(), 4).await;

    let report = gc.run_all().await.expect("after new snapshot");
    assert!(
        !exists(&store, &old_key).await,
        "previous snapshot is removed"
    );
    assert!(exists(&store, &new_key).await, "new live snapshot is kept");
    assert_eq!(report.snapshots_deleted, 1);

    // Repeated passes never remove the live blob.
    let report = gc.run_all().await.expect("repeat gc");
    assert!(exists(&store, &new_key).await);
    assert_eq!(report.snapshots_deleted, 0);
}

#[tokio::test]
async fn unreferenced_snapshot_blob_is_deleted_but_live_blob_is_not() {
    let store = MemoryStore::new();
    let claimed = claim(&store, 9, "n1", 1).await;

    let live_key = blob_key(9, claimed.epoch, 0);
    let orphan_key = blob_key(9, claimed.epoch, 1);
    store
        .put(&live_key, b"live".to_vec())
        .await
        .expect("live blob");
    store
        .put(&orphan_key, b"orphan".to_vec())
        .await
        .expect("orphan blob");
    commit_pointer(&store, 9, "n1", 1, claimed.epoch, live_key.clone(), 0).await;

    let report = Gc::new(store.clone()).run_all().await.expect("gc");

    assert!(exists(&store, &live_key).await);
    assert!(!exists(&store, &orphan_key).await);
    assert_eq!(report.snapshots_deleted, 1);
}

#[tokio::test]
async fn snapshot_blob_without_a_manifest_is_unreferenced_garbage() {
    let store = MemoryStore::new();
    let orphan_key = blob_key(21, 1, 0);
    store
        .put(&orphan_key, b"orphan-before-claim".to_vec())
        .await
        .expect("orphan blob");

    let report = Gc::new(store.clone()).run_all().await.expect("gc");

    assert!(!exists(&store, &orphan_key).await);
    assert_eq!(report.snapshots_deleted, 1);
    assert_eq!(report.skipped, 0);
}

#[tokio::test]
async fn fenced_incarnation_wal_and_safe_seal_marker_are_deleted_when_covered() {
    let store = MemoryStore::new();
    let claimed = claim(&store, 4, "n1", 2).await;
    commit_pointer(
        &store,
        4,
        "n1",
        2,
        claimed.epoch,
        blob_key(4, claimed.epoch, 0),
        0,
    )
    .await;

    let key = put_wal(&store, "n1", 1, &[record(4, 0)]).await;
    let seam = seal_key(&NodeId("n1".to_owned()), Incarnation(1), 1);
    store
        .put_if_absent(&seam, Vec::new())
        .await
        .expect("seal marker");

    let report = Gc::new(store.clone()).run_all().await.expect("gc");

    assert!(
        !exists(&store, &key).await,
        "covered fenced object is garbage"
    );
    assert!(!exists(&store, &seam).await, "safe seal marker is garbage");
    assert_eq!(report.objects_deleted, 2);
    assert_eq!(report.orphans_deleted, 2);
}

struct TestForcer {
    store: MemoryStore,
    calls: Arc<Mutex<Vec<ShardId>>>,
}

#[async_trait]
impl SnapshotForcer for TestForcer {
    async fn force_snapshot(&mut self, shard: ShardId) -> Result<(), SnapshotError> {
        self.calls.lock().expect("calls").push(shard);
        let manifests = ManifestStore::new(self.store.clone());
        let current = manifests.read(shard).await?;
        commit_snapshot(
            &manifests,
            shard,
            current.owner,
            current.incarnation,
            current.epoch,
            SnapshotPointer {
                key: blob_key(shard, current.epoch, 0),
                covered_seq: 0,
                covered_offset: 0,
            },
        )
        .await?;
        Ok(())
    }
}

#[tokio::test]
async fn idle_shard_is_reported_and_forced_exactly_once() {
    let store = MemoryStore::new();
    claim(&store, 11, "n1", 1).await;
    let key = put_wal(&store, "n1", 1, &[record(11, 0)]).await;

    let gc = Gc::new(store.clone());
    let report = gc.run_all().await.expect("scan only");
    assert_eq!(report.force_needed, vec![11]);
    assert!(gc.force_needed(11));
    assert!(exists(&store, &key).await);

    let calls = Arc::new(Mutex::new(Vec::new()));
    let mut forcer = TestForcer {
        store: store.clone(),
        calls: Arc::clone(&calls),
    };

    let report = gc
        .run_with_forcer(WAL_PREFIX, &mut forcer)
        .await
        .expect("forced gc");

    assert_eq!(*calls.lock().expect("calls"), vec![11]);
    assert_eq!(report.forced_snapshots, 1);
    assert!(
        !exists(&store, &key).await,
        "forced snapshot unblocks deletion"
    );
}

#[tokio::test]
async fn malformed_wal_and_manifest_are_skipped_without_panicking() {
    let store = MemoryStore::new();

    let bad_wal = object_key("n1", 1, 0);
    store
        .put(&bad_wal, b"this is not a WAL object".to_vec())
        .await
        .expect("malformed WAL");

    let gc = Gc::new(store.clone());
    let report = gc.run_all().await.expect("gc must not panic");
    assert!(report.skipped >= 1);
    assert!(exists(&store, &bad_wal).await);

    let bad_manifest = manifest_key(12);
    store
        .put(&bad_manifest, b"{not valid json".to_vec())
        .await
        .expect("malformed manifest");
    let wal = put_wal(&store, "n1", 2, &[record(12, 0)]).await;

    let report = gc.run_all().await.expect("gc must still not panic");
    assert!(report.skipped >= 1);
    assert!(exists(&store, &wal).await, "unknown coverage is retained");
}

#[tokio::test]
async fn max_objects_makes_passes_incremental() {
    let store = MemoryStore::new();
    let claimed = claim(&store, 13, "n1", 1).await;
    commit_pointer(
        &store,
        13,
        "n1",
        1,
        claimed.epoch,
        blob_key(13, claimed.epoch, 0),
        300,
    )
    .await;

    let keys = vec![
        put_wal(&store, "n1", 1, &[record(13, 100)]).await,
        put_wal(&store, "n1", 1, &[record(13, 200)]).await,
        put_wal(&store, "n1", 1, &[record(13, 300)]).await,
    ];

    let gc = Gc::with_config(store.clone(), GcConfig::new(1));

    let first = gc.run_all().await.expect("first pass");
    assert_eq!(first.objects_scanned, 1);
    assert_eq!(first.objects_deleted, 1);
    assert!(first.budget_exhausted);
    let mut remaining = 0;
    for key in &keys {
        if exists(&store, key).await {
            remaining += 1;
        }
    }
    assert_eq!(remaining, 2);

    let second = gc.run_all().await.expect("second pass");
    assert_eq!(second.objects_scanned, 1);
    assert_eq!(second.objects_deleted, 1);

    let third = gc.run_all().await.expect("third pass");
    assert_eq!(third.objects_scanned, 1);
    assert_eq!(third.objects_deleted, 1);

    for key in &keys {
        assert!(!exists(&store, key).await);
    }
}
