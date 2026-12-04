use std::sync::Arc;

use aggbalancer_objstore::{LocalStore, conformance};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn local_passes_shared_conformance() {
    let directory = tempfile::tempdir().expect("create temporary root");
    let store = Arc::new(LocalStore::open(directory.path()).expect("open local store"));
    conformance::run_conformance(Arc::clone(&store))
        .await
        .expect("local store must pass the shared conformance suite");
    conformance::run_fault_conformance(store.as_ref())
        .await
        .expect("local store must pass the fault conformance suite");
}
