use aggbalancer_core::ObjectStore;
use aggbalancer_objstore::MemoryStore;

#[tokio::test]
async fn etag_changes_on_every_write_even_with_identical_bytes() {
    let store = MemoryStore::new();
    let first = store
        .put("same", b"bytes".to_vec())
        .await
        .expect("first put");
    let second = store
        .put("same", b"bytes".to_vec())
        .await
        .expect("second put");

    assert_ne!(first.etag, second.etag);
    assert_eq!(first.size, second.size);

    let object = store.get("same").await.expect("get").expect("object");
    assert_eq!(object.meta.etag, second.etag);
    assert_eq!(object.data, b"bytes");
}

#[tokio::test]
async fn clones_share_one_state() {
    let store = MemoryStore::new();
    let clone = store.clone();
    store.put("shared", b"data".to_vec()).await.expect("put");

    let object = clone
        .get("shared")
        .await
        .expect("get through clone")
        .expect("object");
    assert_eq!(object.data, b"data");
}

#[tokio::test]
async fn list_is_lexicographic_and_prefix_scoped() {
    let store = MemoryStore::new();
    for key in ["z/last", "z/first", "a/other"] {
        store.put(key, key.as_bytes().to_vec()).await.expect("put");
    }

    let listed = store.list("z/").await.expect("list");
    let keys: Vec<&str> = listed.iter().map(|meta| meta.key.as_str()).collect();
    assert_eq!(keys, ["z/first", "z/last"]);
}
