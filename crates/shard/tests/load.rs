//! Load accounting tests for `ShardManager`.
//!
//! These drive the manager directly over `MemoryStore`; there are no sleeps.

use std::sync::Arc;

use aggbalancer_core::{
    AckMode, Epoch, FakeClock, Incarnation, Member, MemberState, NodeId, RingDocument, ShardId,
    StreamName, TenantId,
};
use aggbalancer_ingest::IngestEvent;
use aggbalancer_objstore::MemoryStore;
use aggbalancer_plan::{AggregateSpec, Plan};
use aggbalancer_shard::{ShardLoadSample, ShardManager, ShardManagerConfig};

const SHARDS: u32 = 8;

fn node(id: &str) -> NodeId {
    NodeId(id.to_owned())
}

fn ring() -> RingDocument {
    let mut document = RingDocument::new(SHARDS);
    document.version = Epoch(1);
    document.members.push(Member {
        id: node("n1"),
        address: "n1:8080".to_owned(),
        weight: 1.0,
        state: MemberState::Active,
        incarnation: Incarnation(1),
    });
    document
}

fn plan() -> Plan {
    Plan::builder("requests")
        .tumbling(60_000)
        .aggregate(Vec::new(), vec![AggregateSpec::count_all("n")])
        .sink("counts")
        .build()
        .expect("valid plan")
}

fn manager(
    store: &MemoryStore,
    dir: &std::path::Path,
    incarnation: u64,
) -> ShardManager<MemoryStore> {
    ShardManager::from_compiled_plan(
        store.clone(),
        Arc::new(FakeClock::new(1_700_000_000_000)),
        node("n1"),
        Incarnation(incarnation),
        plan().compile().expect("compile"),
        ShardManagerConfig::new(dir),
    )
    .expect("manager")
}

fn event(time_ms: i64, payload: &str) -> IngestEvent {
    IngestEvent::new(time_ms, None, payload.as_bytes().to_vec())
}

#[tokio::test]
async fn counters_track_events_and_payload_bytes() {
    let store = MemoryStore::new();
    let dir = tempfile::tempdir().expect("tempdir");
    let manager = manager(&store, dir.path(), 1);
    manager.apply_ring(&ring()).await.expect("apply ring");

    let baseline: std::collections::BTreeMap<ShardId, ShardLoadSample> = manager.load_snapshot();
    assert_eq!(
        baseline.len(),
        SHARDS as usize,
        "every serving shard is sampled"
    );
    assert!(baseline.values().all(|sample| sample.events_appended == 0));

    let shard = 0;
    let first = [
        event(1_000, r#"{"ts":1000,"route":"a"}"#),
        event(2_000, r#"{"ts":2000,"route":"b"}"#),
    ];
    let first_bytes: u64 = first.iter().map(|event| event.payload.len() as u64).sum();
    manager
        .append(
            &TenantId("acme".to_owned()),
            &StreamName("requests".to_owned()),
            shard,
            &first,
            AckMode::Fsync,
        )
        .await
        .expect("append first batch");

    let mid = manager.load_snapshot();
    let sample = mid.get(&shard).expect("shard sample");
    assert_eq!(sample.events_appended, 2);
    assert_eq!(sample.bytes_appended, first_bytes);
    assert_eq!(
        sample.delta_since(baseline.get(&shard)).events,
        2,
        "delta from the baseline includes the first batch"
    );
    assert_eq!(sample.delta_since(baseline.get(&shard)).bytes, first_bytes);
    assert_eq!(
        sample.delta_since(None).events,
        0,
        "a missing baseline must not turn totals into a rate spike"
    );

    let second = [event(3_000, r#"{"ts":3000,"route":"c","extra":true}"#)];
    let second_bytes = second[0].payload.len() as u64;
    manager
        .append(
            &TenantId("acme".to_owned()),
            &StreamName("requests".to_owned()),
            shard,
            &second,
            AckMode::Fsync,
        )
        .await
        .expect("append second batch");

    let after = manager.load_snapshot();
    let sample = after.get(&shard).expect("shard sample");
    assert_eq!(sample.events_appended, 3);
    assert_eq!(sample.bytes_appended, first_bytes + second_bytes);
    let delta = sample.delta_since(mid.get(&shard));
    assert_eq!(delta.events, 1);
    assert_eq!(delta.bytes, second_bytes);

    // State size is refreshed on demand, not on the append path.
    manager.refresh_state_bytes().await;
    let refreshed = manager.load_snapshot();
    assert!(
        refreshed[&shard].state_bytes > 0,
        "the engine state estimate should be populated by refresh_state_bytes"
    );
}

#[tokio::test]
async fn counters_reset_on_manager_restart() {
    let store = MemoryStore::new();
    let dir = tempfile::tempdir().expect("tempdir");
    let first = manager(&store, &dir.path().join("first"), 1);
    first.apply_ring(&ring()).await.expect("apply first ring");
    first
        .append(
            &TenantId("acme".to_owned()),
            &StreamName("requests".to_owned()),
            0,
            &[event(1_000, r#"{"ts":1000}"#)],
            AckMode::Fsync,
        )
        .await
        .expect("append");
    assert_eq!(first.load_snapshot()[&0].events_appended, 1);

    // A new manager is a new node incarnation: counters start at zero even
    // though it recovers the same shards from object storage.
    let second = manager(&store, &dir.path().join("second"), 2);
    second.apply_ring(&ring()).await.expect("apply second ring");
    let snapshot = second.load_snapshot();
    assert_eq!(snapshot.len(), SHARDS as usize);
    assert!(
        snapshot.values().all(|sample| sample.events_appended == 0),
        "counters must reset for a new incarnation"
    );
    assert!(
        snapshot.values().all(|sample| sample.bytes_appended == 0),
        "counters must reset for a new incarnation"
    );
}
