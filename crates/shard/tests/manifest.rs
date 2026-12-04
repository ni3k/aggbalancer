use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use aggbalancer_core::object_store::StoreResult;
use aggbalancer_core::{
    AckMode, Incarnation, NodeId, Object, ObjectMeta, ObjectStore, PutOutcome, ShardId,
};
use aggbalancer_objstore::MemoryStore;
use aggbalancer_shard::manifest::{
    Fence, MANIFEST_NAME, Manifest, ManifestError, ManifestState, ManifestStore, SealOutcome,
    SnapshotPointer, decode_manifest, encode_manifest, manifest_key, parse_manifest_key, seal_key,
};
use aggbalancer_wal::{Record, Uploader, UploaderConfig, WalError, WalObjectReader, object_key};
use async_trait::async_trait;

const SHARD: ShardId = 17;

fn node(id: &str) -> NodeId {
    NodeId(id.to_owned())
}

fn incarnation(value: u64) -> Incarnation {
    Incarnation(value)
}

/// A MemoryStore that releases the first two manifest reads from behind a
/// barrier. Both concurrent claims therefore read the same absent/current
/// version and race on the actual conditional write.
#[derive(Clone)]
struct RacingStore {
    inner: MemoryStore,
    manifest_key: String,
    barrier: Arc<tokio::sync::Barrier>,
    manifest_reads: Arc<AtomicUsize>,
}

impl RacingStore {
    fn new(inner: MemoryStore, shard: ShardId) -> Self {
        Self {
            inner,
            manifest_key: manifest_key(shard),
            barrier: Arc::new(tokio::sync::Barrier::new(2)),
            manifest_reads: Arc::new(AtomicUsize::new(0)),
        }
    }
}

#[async_trait]
impl ObjectStore for RacingStore {
    async fn get(&self, key: &str) -> StoreResult<Option<Object>> {
        let object = self.inner.get(key).await?;
        if key == self.manifest_key && self.manifest_reads.fetch_add(1, Ordering::SeqCst) < 2 {
            self.barrier.wait().await;
        }
        Ok(object)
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
async fn concurrent_claims_have_exactly_one_winner_and_the_loser_can_retry() {
    let inner = MemoryStore::new();
    let racing = RacingStore::new(inner.clone(), SHARD);
    let first = ManifestStore::new(racing.clone());
    let second = ManifestStore::new(racing);

    let (first_result, second_result) = tokio::join!(
        first.claim(SHARD, node("n1"), incarnation(1)),
        second.claim(SHARD, node("n2"), incarnation(1)),
    );

    let winners = usize::from(first_result.is_ok()) + usize::from(second_result.is_ok());
    assert_eq!(winners, 1, "exactly one concurrent claim must win");

    let winner = match (&first_result, &second_result) {
        (Ok(manifest), Err(_)) | (Err(_), Ok(manifest)) => manifest,
        _ => panic!("expected exactly one winner, got {first_result:?} / {second_result:?}"),
    };
    assert_eq!(winner.epoch, 1);
    assert_eq!(winner.state, ManifestState::Owned);

    let loser = match (&first_result, &second_result) {
        (Err(error), Ok(_)) | (Ok(_), Err(error)) => error,
        _ => unreachable!(),
    };
    match loser {
        ManifestError::LostRace {
            shard,
            expected_epoch,
            attempted_epoch,
        } => {
            assert_eq!(*shard, SHARD);
            assert_eq!(*expected_epoch, None);
            assert_eq!(*attempted_epoch, 1);
        }
        other => panic!("loser must get LostRace, got {other:?}"),
    }

    // The loser retries from a fresh read and observes the winner's epoch.
    let (loser_store, loser_owner) = if first_result.is_err() {
        (&first, "n1")
    } else {
        (&second, "n2")
    };
    let retried = loser_store
        .claim(SHARD, node(loser_owner), incarnation(1))
        .await
        .unwrap();
    assert_eq!(retried.epoch, 2);
    assert_eq!(retried.owner, node(loser_owner));

    let stored = ManifestStore::new(inner)
        .read(SHARD)
        .await
        .expect("manifest");
    assert_eq!(stored.epoch, 2, "epoch must be monotonic");
}

#[tokio::test]
async fn release_then_claim_takes_over_with_a_higher_epoch_and_no_replay() {
    let store = ManifestStore::new(MemoryStore::new());
    let first = store
        .claim(SHARD, node("n1"), incarnation(1))
        .await
        .unwrap();
    assert_eq!(first.epoch, 1);

    let released = store
        .release_at(SHARD, node("n1"), incarnation(1), 1_700_000_000_123)
        .await
        .unwrap();
    assert_eq!(released.epoch, 2);
    assert_eq!(released.state, ManifestState::Released);
    assert_eq!(released.released_at_ms, Some(1_700_000_000_123));
    assert_eq!(released.owner, node("n1"));

    // The old writer is fenced immediately after the release.
    let old_fence = Fence::from_manifest(&first);
    match old_fence.check(store.store()).await {
        Err(ManifestError::Fenced(_)) => {}
        other => panic!("expected Fenced after release, got {other:?}"),
    }

    let second = store
        .claim(SHARD, node("n2"), incarnation(1))
        .await
        .unwrap();
    assert_eq!(second.epoch, 3, "claim after release must raise the epoch");
    assert_eq!(second.state, ManifestState::Owned);
    assert_eq!(second.owner, node("n2"));
    assert_eq!(second.released_at_ms, None);
    assert!(
        store
            .is_owner(SHARD, &node("n2"), incarnation(1))
            .await
            .unwrap()
    );
    assert!(
        !store
            .is_owner(SHARD, &node("n1"), incarnation(1))
            .await
            .unwrap()
    );
}

#[tokio::test]
async fn zombie_writer_fails_the_manifest_cas_and_collides_with_the_seal() {
    let memory = MemoryStore::new();
    let store = ManifestStore::new(memory.clone());

    let first = store
        .claim(SHARD, node("n1"), incarnation(1))
        .await
        .unwrap();
    assert_eq!(first.epoch, 1);
    let zombie_fence = Fence::from_manifest(&first);

    // Capture the manifest object the zombie would still try to write.
    let stale_manifest = memory
        .get(&manifest_key(SHARD))
        .await
        .unwrap()
        .expect("manifest object");

    // The old writer uploads one WAL object at sequence 0.
    let mut zombie_uploader = Uploader::from_store(
        memory.clone(),
        node("n1"),
        incarnation(1),
        UploaderConfig::default(),
    );
    let first_batch = vec![Record::new(SHARD, 1_000, b"first").with_seq(0)];
    let uploaded = zombie_uploader
        .submit(&first_batch, AckMode::Upload)
        .await
        .unwrap();
    assert_eq!(uploaded.objects.len(), 1);
    assert_eq!(uploaded.objects[0].key, object_key("n1", 1, 0));

    // The new owner seals the old WAL at sequence 1, then claims epoch 2.
    let takeover = store
        .takeover(SHARD, node("n2"), incarnation(1), 1)
        .await
        .unwrap();
    assert_eq!(takeover.seal, Some(SealOutcome::Sealed));
    assert_eq!(takeover.previous.as_ref().unwrap().epoch, 1);
    assert_eq!(takeover.manifest.epoch, 2);
    assert_eq!(takeover.manifest.owner, node("n2"));

    let expected_seal = seal_key(&node("n1"), incarnation(1), 1);
    assert_eq!(
        expected_seal,
        format!("{}.seal", object_key("n1", 1, 1)),
        "the source helper must agree with the real WAL object key format"
    );
    assert!(
        memory.get(&expected_seal).await.unwrap().is_some(),
        "takeover must write the seal before claiming"
    );

    // The zombie's manifest CAS uses the stale etag and loses.
    let stale_write = memory
        .put_if_match(
            &manifest_key(SHARD),
            stale_manifest.data,
            &stale_manifest.meta.etag,
        )
        .await
        .unwrap();
    assert_eq!(stale_write, PutOutcome::PreconditionFailed);

    // Its ownership checks and manifest writes are fenced.
    match zombie_fence.check(&memory).await {
        Err(ManifestError::Fenced(fenced)) => {
            assert_eq!(fenced.expected_epoch, 1);
            assert_eq!(fenced.current.as_ref().unwrap().epoch, 2);
        }
        other => panic!("expected Fenced for zombie check, got {other:?}"),
    }
    match store.release(SHARD, node("n1"), incarnation(1)).await {
        Err(ManifestError::Fenced(_)) => {}
        other => panic!("expected Fenced when the zombie releases, got {other:?}"),
    }
    assert!(
        !store
            .is_owner(SHARD, &node("n1"), incarnation(1))
            .await
            .unwrap()
    );

    // Its next upload at the sealed sequence collides and maps to Fenced.
    let next_batch = vec![Record::new(SHARD, 1_001, b"zombie").with_seq(1)];
    let mut acknowledged = 0usize;
    match zombie_uploader.submit(&next_batch, AckMode::Upload).await {
        Err(WalError::Fenced { key }) => {
            assert_eq!(key, object_key("n1", 1, 1));
            let mapped = zombie_fence.upload_collision(key);
            match mapped {
                ManifestError::Fenced(fenced) => {
                    assert_eq!(
                        fenced.object.as_deref(),
                        Some("wal/n1/1/00000000000000000001")
                    );
                    assert_eq!(fenced.expected_epoch, 1);
                }
                other => panic!("expected mapped Fenced, got {other:?}"),
            }
        }
        Ok(outcome) => acknowledged += outcome.records_uploaded(),
        Err(other) => panic!("expected WAL Fenced collision, got {other:?}"),
    }
    assert_eq!(acknowledged, 0, "a fenced writer acknowledges nothing");
}

#[tokio::test]
async fn sealing_is_idempotent_and_existing_objects_count_as_sealed() {
    let memory = MemoryStore::new();
    let store = ManifestStore::new(memory.clone());
    let key = seal_key(&node("n1"), incarnation(7), 42);

    assert_eq!(
        store.seal(&node("n1"), incarnation(7), 42).await.unwrap(),
        SealOutcome::Sealed
    );
    assert_eq!(
        store.seal(&node("n1"), incarnation(7), 42).await.unwrap(),
        SealOutcome::AlreadySealed
    );
    let sealed = memory.get(&key).await.unwrap().expect("seal object");
    assert!(sealed.data.is_empty(), "a seal is a zero-byte object");

    // The sequence barrier at the real upload key is a valid, empty WAL object
    // so recovery can open it without treating the seal as corruption.
    let barrier_key = object_key("n1", 7, 42);
    let reader = WalObjectReader::open(&memory, barrier_key)
        .await
        .expect("sequence barrier must be a readable WAL object");
    assert!(reader.read_shard(SHARD, 0).await.unwrap().is_empty());

    // A different pre-existing object at the same key is also already sealed.
    let other = seal_key(&node("n2"), incarnation(1), 9);
    memory
        .put_if_absent(&other, b"not-a-seal".to_vec())
        .await
        .unwrap();
    assert_eq!(
        store.seal(&node("n2"), incarnation(1), 9).await.unwrap(),
        SealOutcome::AlreadySealed
    );
}

#[tokio::test]
async fn missing_and_malformed_manifests_are_typed_errors_without_panics() {
    let memory = MemoryStore::new();
    let store = ManifestStore::new(memory.clone());
    let key = manifest_key(SHARD);

    match store.read(SHARD).await {
        Err(ManifestError::NotFound(shard)) => assert_eq!(shard, SHARD),
        other => panic!("expected NotFound, got {other:?}"),
    }
    assert!(store.read_optional(SHARD).await.unwrap().is_none());
    assert!(
        !store
            .is_owner(SHARD, &node("n1"), incarnation(1))
            .await
            .unwrap()
    );

    memory.put(&key, b"{not json".to_vec()).await.unwrap();
    match store.read(SHARD).await {
        Err(ManifestError::BadJson { .. }) => {}
        other => panic!("expected BadJson, got {other:?}"),
    }

    memory
        .put(
            &key,
            br#"{"shard":17,"epoch":1,"owner":"n1","incarnation":1}"#.to_vec(),
        )
        .await
        .unwrap();
    match store.read(SHARD).await {
        Err(ManifestError::BadSchema { .. }) => {}
        other => panic!("expected BadSchema for missing state, got {other:?}"),
    }

    memory
        .put(
            &key,
            br#"{"shard":17,"epoch":1,"owner":"n1","incarnation":1,"state":"sideways"}"#.to_vec(),
        )
        .await
        .unwrap();
    match store.read(SHARD).await {
        Err(ManifestError::BadSchema { .. }) => {}
        other => panic!("expected BadSchema for unknown state, got {other:?}"),
    }

    memory
        .put(
            &key,
            br#"{"shard":18,"epoch":1,"owner":"n1","incarnation":1,"state":"owned"}"#.to_vec(),
        )
        .await
        .unwrap();
    match store.read(SHARD).await {
        Err(ManifestError::BadSchema { .. }) => {}
        other => panic!("expected BadSchema for wrong shard, got {other:?}"),
    }

    memory
        .put(
            &key,
            br#"{"shard":17,"epoch":1,"owner":"n1","incarnation":1,"state":"owned","extra":true}"#
                .to_vec(),
        )
        .await
        .unwrap();
    match store.read(SHARD).await {
        Err(ManifestError::BadSchema { .. }) => {}
        other => panic!("expected BadSchema for unknown field, got {other:?}"),
    }

    // Direct decoders never panic either.
    match decode_manifest(&key, b"null") {
        Err(ManifestError::BadSchema { .. }) => {}
        other => panic!("expected BadSchema for null, got {other:?}"),
    }
    let zero_epoch = Manifest {
        shard: SHARD,
        epoch: 0,
        owner: node("n1"),
        incarnation: incarnation(1),
        state: ManifestState::Owned,
        snapshot: None,
        released_at_ms: None,
    };
    assert!(encode_manifest(&zero_epoch).is_err());

    assert_eq!(manifest_key(17), "shards/17/manifest");
    assert_eq!(parse_manifest_key(&manifest_key(17)), Some(17));
    assert_eq!(
        parse_manifest_key(&format!("shards/17/{MANIFEST_NAME}/extra")),
        None
    );
}

#[test]
fn manifest_json_uses_the_documented_fields_and_round_trips() {
    let manifest = Manifest {
        shard: SHARD,
        epoch: 42,
        owner: node("n3"),
        incarnation: incarnation(7),
        state: ManifestState::Owned,
        snapshot: Some(SnapshotPointer {
            key: format!("shards/{SHARD}/snap/42-9"),
            covered_seq: 881,
            covered_offset: 1_048_576,
        }),
        released_at_ms: None,
    };
    let bytes = encode_manifest(&manifest).unwrap();
    let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(json["shard"], SHARD);
    assert_eq!(json["epoch"], 42);
    assert_eq!(json["owner"], "n3");
    assert_eq!(json["incarnation"], 7);
    assert_eq!(json["state"], "owned");
    assert_eq!(json["snapshot"]["covered_seq"], 881);
    assert_eq!(json["snapshot"]["covered_offset"], 1_048_576);
    assert!(json["released_at_ms"].is_null());

    let decoded = decode_manifest(&manifest_key(SHARD), &bytes).unwrap();
    assert_eq!(decoded, manifest);

    // The two optional fields may be absent entirely.
    let released = decode_manifest(
        &manifest_key(SHARD),
        br#"{"shard":17,"epoch":3,"owner":"n1","incarnation":2,"state":"released"}"#,
    )
    .unwrap();
    assert_eq!(released.state, ManifestState::Released);
    assert_eq!(released.snapshot, None);
    assert_eq!(released.released_at_ms, None);
}

#[tokio::test]
async fn epoch_never_decreases_and_a_stale_epoch_cannot_write() {
    let store = ManifestStore::new(MemoryStore::new());
    let first = store
        .claim(SHARD, node("n1"), incarnation(1))
        .await
        .unwrap();
    assert_eq!(first.epoch, 1);

    let snapshot = SnapshotPointer {
        key: format!("shards/{SHARD}/snap/1-0"),
        covered_seq: 10,
        covered_offset: 1_024,
    };
    let committed = store
        .commit_snapshot(SHARD, node("n1"), incarnation(1), 1, snapshot.clone())
        .await
        .unwrap();
    assert_eq!(committed.epoch, 2);
    assert_eq!(committed.snapshot.as_ref(), Some(&snapshot));

    // A fence from the original claim is stale after the snapshot commit.
    match Fence::from_manifest(&first).check(store.store()).await {
        Err(ManifestError::Fenced(_)) => {}
        other => panic!("expected stale epoch to be fenced, got {other:?}"),
    }

    // Writing with the stale epoch is refused even for the real owner.
    match store
        .commit_snapshot(SHARD, node("n1"), incarnation(1), 1, snapshot.clone())
        .await
    {
        Err(ManifestError::Fenced(fenced)) => assert_eq!(fenced.expected_epoch, 1),
        other => panic!("expected stale snapshot commit to be fenced, got {other:?}"),
    }

    let released = store
        .release_at(SHARD, node("n1"), incarnation(1), 99)
        .await
        .unwrap();
    assert_eq!(released.epoch, 3);
    assert_eq!(released.snapshot.as_ref(), Some(&snapshot));

    let claimed = store
        .claim(SHARD, node("n2"), incarnation(1))
        .await
        .unwrap();
    assert_eq!(claimed.epoch, 4);
    assert_eq!(claimed.snapshot.as_ref(), Some(&snapshot));

    // The old owner at epoch 1 cannot release, and the new owner cannot use
    // the epoch it would have had before the claim.
    assert!(matches!(
        store.release(SHARD, node("n1"), incarnation(1)).await,
        Err(ManifestError::Fenced(_))
    ));
    assert!(matches!(
        store
            .commit_snapshot(SHARD, node("n2"), incarnation(1), 3, snapshot)
            .await,
        Err(ManifestError::Fenced(_))
    ));

    let epochs = [first.epoch, committed.epoch, released.epoch, claimed.epoch];
    assert!(
        epochs.windows(2).all(|window| window[0] < window[1]),
        "epochs must strictly increase: {epochs:?}"
    );
}
