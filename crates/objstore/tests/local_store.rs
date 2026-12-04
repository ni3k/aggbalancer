use aggbalancer_core::{ObjectStore, PutOutcome};
use aggbalancer_objstore::LocalStore;

#[tokio::test]
async fn restart_preserves_objects_etags_ranges_and_listing() {
    let directory = tempfile::tempdir().expect("create temporary root");
    let key = "wal/node-1/00000000000000000001";
    let etag;

    {
        let store = LocalStore::open(directory.path()).expect("open store");
        let meta = store
            .put(key, b"wal body".to_vec())
            .await
            .expect("put wal object");
        etag = meta.etag;
        store
            .put("results/view/1/0000000000000001", b"result".to_vec())
            .await
            .expect("put result");
    }

    let store = LocalStore::open(directory.path()).expect("reopen store");

    let object = store
        .get(key)
        .await
        .expect("get after reopen")
        .expect("object after reopen");
    assert_eq!(object.data, b"wal body");
    assert_eq!(object.meta.etag, etag);

    assert_eq!(
        store
            .get_range(key, 4, 8)
            .await
            .expect("range after reopen"),
        Some(b"body".to_vec())
    );
    assert_eq!(
        store.get_range(key, 0, 1_000).await.expect("clamped range"),
        Some(b"wal body".to_vec())
    );
    assert_eq!(
        store
            .get_range(key, 100, 200)
            .await
            .expect("past-end range"),
        Some(Vec::new())
    );

    let listed = store.list("wal/").await.expect("list after reopen");
    assert_eq!(listed.len(), 1);
    assert_eq!(listed[0].key, key);
    assert_eq!(listed[0].etag, etag);

    assert_eq!(
        store
            .put_if_absent(key, b"duplicate".to_vec())
            .await
            .expect("put_if_absent after reopen"),
        PutOutcome::PreconditionFailed
    );

    match store
        .put_if_match(key, b"wal body 2".to_vec(), &etag)
        .await
        .expect("put_if_match with persisted etag")
    {
        PutOutcome::Stored(meta) => assert_ne!(meta.etag, etag),
        PutOutcome::PreconditionFailed => {
            panic!("persisted etag was not accepted after reopen")
        }
    }
}

#[tokio::test]
async fn keys_cannot_escape_the_root() {
    let parent = tempfile::tempdir().expect("create temporary parent");
    let root = parent.path().join("store");
    let store = LocalStore::open(&root).expect("open store");

    let hostile = [
        "../escape",
        "../../escape",
        "/absolute/escape",
        "a/../../escape",
        "..%2Fescape",
        ".hidden/../../escape",
    ];
    for key in hostile {
        store
            .put(key, b"contained".to_vec())
            .await
            .expect("hostile key should still be stored safely");
    }

    for entry in std::fs::read_dir(parent.path()).expect("read parent") {
        let entry = entry.expect("entry");
        assert_eq!(
            entry.path(),
            root,
            "a key escaped the configured root: {:?}",
            entry.path()
        );
    }
}

#[tokio::test]
async fn encoded_components_keep_keys_distinct_and_listable() {
    let directory = tempfile::tempdir().expect("create temporary root");
    let store = LocalStore::open(directory.path()).expect("open store");

    store.put("a/b", b"one".to_vec()).await.expect("put a/b");
    store.put("a//b", b"two".to_vec()).await.expect("put a//b");
    store
        .put("a/./b", b"three".to_vec())
        .await
        .expect("put a/./b");

    let long_component = "x".repeat(600);
    let long_key = format!("long/{long_component}");
    store
        .put(&long_key, b"long".to_vec())
        .await
        .expect("put long key");

    assert_eq!(
        store.get("a/b").await.expect("get a/b").expect("a/b").data,
        b"one"
    );
    assert_eq!(
        store
            .get("a//b")
            .await
            .expect("get a//b")
            .expect("a//b")
            .data,
        b"two"
    );
    assert_eq!(
        store
            .get("a/./b")
            .await
            .expect("get a/./b")
            .expect("a/./b")
            .data,
        b"three"
    );

    let listed = store.list("a/").await.expect("list a/");
    let keys: Vec<&str> = listed.iter().map(|meta| meta.key.as_str()).collect();
    assert_eq!(keys, ["a/./b", "a//b", "a/b"]);

    let long_listed = store.list("long/").await.expect("list long/");
    assert_eq!(long_listed.len(), 1);
    assert_eq!(long_listed[0].key, long_key);
}

#[tokio::test]
async fn empty_key_is_rejected() {
    let directory = tempfile::tempdir().expect("create temporary root");
    let store = LocalStore::open(directory.path()).expect("open store");
    assert!(store.put("", b"data".to_vec()).await.is_err());
}
