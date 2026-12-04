use std::sync::Arc;

use aggbalancer_objstore::{MemoryStore, conformance};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn memory_passes_shared_conformance() {
    let store = Arc::new(MemoryStore::new());
    conformance::run_conformance(Arc::clone(&store))
        .await
        .expect("memory store must pass the shared conformance suite");
    conformance::run_fault_conformance(store.as_ref())
        .await
        .expect("memory store must pass the fault conformance suite");
}
