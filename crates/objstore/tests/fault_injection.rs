use std::sync::Arc;
use std::time::{Duration, Instant};

use aggbalancer_core::{ObjectStore, StoreError};
use aggbalancer_objstore::{FaultPlan, FaultyStore, MemoryStore, Operation};

#[tokio::test]
async fn fail_next_applies_to_the_next_n_operations_then_recovers() {
    let store = MemoryStore::new();
    let faulty = FaultyStore::new(&store, FaultPlan::seeded(1).with_fail_next(2));

    assert!(matches!(
        faulty.get("missing").await,
        Err(StoreError::Injected(_))
    ));
    assert!(matches!(
        faulty.list("").await,
        Err(StoreError::Injected(_))
    ));
    assert_eq!(faulty.get("missing").await.expect("third get"), None);
}

#[tokio::test]
async fn failed_write_leaves_no_object() {
    let store = MemoryStore::new();
    let faulty = FaultyStore::new(
        &store,
        FaultPlan::seeded(2).with_fail_next_for(Operation::Put, 1),
    );

    assert!(matches!(
        faulty.put("key", b"value".to_vec()).await,
        Err(StoreError::Injected(_))
    ));
    assert_eq!(store.get("key").await.expect("get"), None);
}

#[tokio::test]
async fn lost_response_commits_the_object() {
    let store = MemoryStore::new();
    let faulty = FaultyStore::new(
        &store,
        FaultPlan::seeded(3).with_lost_response_next_for(Operation::PutIfAbsent, 1),
    );

    assert!(matches!(
        faulty.put_if_absent("key", b"value".to_vec()).await,
        Err(StoreError::Injected(_))
    ));
    let object = store
        .get("key")
        .await
        .expect("get")
        .expect("lost-response write must still be present");
    assert_eq!(object.data, b"value");
}

#[tokio::test]
async fn per_operation_delay_is_applied() {
    let store = MemoryStore::new();
    let delay = Duration::from_millis(30);
    let faulty = FaultyStore::new(
        &store,
        FaultPlan::seeded(4).with_delay(Operation::Put, delay),
    );

    let started = Instant::now();
    faulty.put("key", b"value".to_vec()).await.expect("put");
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(20),
        "expected a delay of about {delay:?}, measured {elapsed:?}"
    );
}

#[tokio::test]
async fn seeded_probability_rules_replay_the_same_pattern() {
    let first = Arc::new(MemoryStore::new());
    let second = Arc::new(MemoryStore::new());
    first
        .put("key", b"value".to_vec())
        .await
        .expect("setup first");
    second
        .put("key", b"value".to_vec())
        .await
        .expect("setup second");

    let plan = FaultPlan::seeded(0x5EED).with_fail_probability(Operation::Get, 0.5);
    let faulty_first = FaultyStore::new(first.as_ref(), plan.clone());
    let faulty_second = FaultyStore::new(second.as_ref(), plan);

    let mut first_pattern = Vec::new();
    let mut second_pattern = Vec::new();
    for _ in 0..32 {
        first_pattern.push(faulty_first.get("key").await.is_err());
        second_pattern.push(faulty_second.get("key").await.is_err());
    }

    assert_eq!(first_pattern, second_pattern);
    assert!(
        first_pattern.iter().any(|failed| *failed),
        "the probability rule should fail at least one operation"
    );
    assert!(
        first_pattern.iter().any(|failed| !*failed),
        "the probability rule should let at least one operation through"
    );
}

#[tokio::test]
async fn lost_response_counters_only_consume_successful_writes() {
    let store = MemoryStore::new();
    store.put("existing", b"old".to_vec()).await.expect("setup");
    let faulty = FaultyStore::new(&store, FaultPlan::seeded(5).with_lost_response_next(1));

    // A failed precondition is not a successful write, so the lost-response
    // budget must not be consumed by it.
    assert_eq!(
        faulty
            .put_if_absent("existing", b"new".to_vec())
            .await
            .expect("precondition"),
        aggbalancer_core::PutOutcome::PreconditionFailed
    );
    assert!(matches!(
        faulty.put("new", b"value".to_vec()).await,
        Err(StoreError::Injected(_))
    ));
    assert!(store.get("new").await.expect("get").is_some());
}
