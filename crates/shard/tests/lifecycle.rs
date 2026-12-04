//! End-to-end lifecycle tests over `MemoryStore`, `FakeClock` and a
//! tempfile-backed local WAL.

use std::path::Path;
use std::sync::Arc;

use aggbalancer_coord::LeaseStore;
use aggbalancer_core::{
    AckMode, Epoch, Incarnation, Member, MemberState, NodeId, ObjectStore, RingDocument, ShardId,
    StreamName, TenantId,
};
use aggbalancer_ingest::{IngestEvent, ShardSink};
use aggbalancer_objstore::MemoryStore;
use aggbalancer_placement::RendezvousPlacement;
use aggbalancer_plan::{AggregateSpec, CompiledPlan, Engine, Expr, GroupKey, Plan, Value};
use aggbalancer_shard::{
    ManifestState, ManifestStore, ShardError, ShardManager, ShardManagerConfig, ShardState,
    SnapshotError, SnapshotPointer,
};

const SHARDS: u32 = 8;
const VIEW: &str = "routes";
const WINDOW_MS: i64 = 60_000;

fn node(id: &str) -> NodeId {
    NodeId(id.to_owned())
}

fn test_plan() -> CompiledPlan {
    Plan::builder("requests")
        .tumbling(WINDOW_MS)
        .aggregate(
            vec![GroupKey::new("route", Expr::column("route"))],
            vec![
                AggregateSpec::count_all("n"),
                AggregateSpec::sum("total", Expr::column("latency_ms")),
            ],
        )
        .sink(VIEW)
        .compile()
        .expect("valid test plan")
}

fn ring(version: u64, members: &[(&str, MemberState)]) -> RingDocument {
    let mut document = RingDocument::new(SHARDS);
    document.version = Epoch(version);
    document.members = members
        .iter()
        .map(|(id, state)| Member {
            id: node(id),
            address: format!("{id}:8080"),
            weight: 1.0,
            state: *state,
            incarnation: Incarnation(1),
        })
        .collect();
    document
}

fn owned_shard(document: &RingDocument, owner: &str) -> ShardId {
    let assignment = RendezvousPlacement.assign(document).expect("placement");
    assignment
        .iter()
        .position(|candidate| candidate == &node(owner))
        .map(|shard| shard as ShardId)
        .expect("node owns at least one shard")
}

fn event(time_ms: i64, id: &str, route: &str, latency: i64) -> IngestEvent {
    let payload =
        format!(r#"{{"id":"{id}","route":"{route}","latency_ms":{latency},"ts":{time_ms}}}"#);
    IngestEvent::new(time_ms, Some(id.to_owned()), payload)
}

fn manager(
    store: &MemoryStore,
    clock: &Arc<aggbalancer_core::FakeClock>,
    base: &Path,
    config: &ShardManagerConfig,
    id: &str,
    incarnation: u64,
    plan: &CompiledPlan,
) -> ShardManager<MemoryStore> {
    let config = ShardManagerConfig {
        local_wal_dir: base.join(id),
        ..config.clone()
    };
    ShardManager::from_compiled_plan(
        store.clone(),
        clock.clone(),
        node(id),
        Incarnation(incarnation),
        plan.clone(),
        config,
    )
    .expect("manager")
}

fn clean_engine(plan: &CompiledPlan, events: &[IngestEvent]) -> Engine {
    let mut engine = Engine::new(plan.clone());
    for event in events {
        engine
            .push(event.to_plan_event().expect("plan event"))
            .expect("clean apply");
    }
    engine
}

fn query_count(rows: &[aggbalancer_plan::OutputRow], route: &str) -> i64 {
    let group = vec![Value::Str(route.to_owned())];
    let row = rows
        .iter()
        .find(|row| row.group == group)
        .expect("group row");
    match row.get("n") {
        Some(Value::Int(count)) => *count,
        other => panic!("expected integer count, got {other:?}"),
    }
}

#[tokio::test]
async fn ring_change_recovers_claims_serves_then_releases() {
    let store = MemoryStore::new();
    let clock = Arc::new(aggbalancer_core::FakeClock::new(1_700_000_000_000));
    let dir = tempfile::tempdir().expect("tempdir");
    let plan = test_plan();
    let config = ShardManagerConfig::new(dir.path());
    let first = ring(
        1,
        &[("n1", MemberState::Active), ("n2", MemberState::Active)],
    );
    let shard = owned_shard(&first, "n1");
    let manager = manager(&store, &clock, dir.path(), &config, "n1", 1, &plan);

    manager.apply_ring(&first).await.expect("assign");
    assert_eq!(manager.shard_state(shard), Some(ShardState::Serving));
    let claimed = manager.manifests().read(shard).await.expect("manifest");
    assert_eq!(claimed.owner, node("n1"));
    assert_eq!(claimed.incarnation, Incarnation(1));
    assert_eq!(claimed.state, ManifestState::Owned);

    manager
        .append(
            &TenantId("acme".to_owned()),
            &StreamName("requests".to_owned()),
            shard,
            &[event(1_000, "a", "alpha", 10)],
            AckMode::Upload,
        )
        .await
        .expect("serve");

    let second = ring(
        2,
        &[("n1", MemberState::Draining), ("n2", MemberState::Active)],
    );
    manager.apply_ring(&second).await.expect("release");
    assert_eq!(manager.shard_state(shard), Some(ShardState::Stopped));
    let released = manager.manifests().read(shard).await.expect("manifest");
    assert_eq!(released.state, ManifestState::Released);
    assert_eq!(released.owner, node("n1"));
}

#[tokio::test]
async fn only_the_assigned_owner_accepts_appends() {
    let store = MemoryStore::new();
    let clock = Arc::new(aggbalancer_core::FakeClock::new(1_700_000_000_000));
    let dir = tempfile::tempdir().expect("tempdir");
    let plan = test_plan();
    let config = ShardManagerConfig::new(dir.path());
    let document = ring(
        1,
        &[("n1", MemberState::Active), ("n2", MemberState::Active)],
    );
    let shard = owned_shard(&document, "n1");
    let owner = manager(&store, &clock, dir.path(), &config, "n1", 1, &plan);
    let other = manager(&store, &clock, dir.path(), &config, "n2", 1, &plan);
    owner.apply_ring(&document).await.expect("n1 ring");
    other.apply_ring(&document).await.expect("n2 ring");

    let error = other
        .append(
            &TenantId("acme".to_owned()),
            &StreamName("requests".to_owned()),
            shard,
            &[event(1_000, "x", "alpha", 10)],
            AckMode::Upload,
        )
        .await
        .expect_err("non-owner must reject");
    match error {
        ShardError::NotOwner {
            shard: rejected,
            node: rejecting,
            ..
        } => {
            assert_eq!(rejected, shard);
            assert_eq!(rejecting, node("n2"));
        }
        other => panic!("expected NotOwner, got {other:?}"),
    }

    owner
        .append(
            &TenantId("acme".to_owned()),
            &StreamName("requests".to_owned()),
            shard,
            &[event(1_000, "ok", "alpha", 10)],
            AckMode::Upload,
        )
        .await
        .expect("owner accepts");

    // The ingest seam maps the typed failure to a retryable owner error.
    let trait_error = ShardSink::append(
        &other,
        &TenantId("acme".to_owned()),
        &StreamName("requests".to_owned()),
        shard,
        &[event(2_000, "y", "alpha", 10)],
        AckMode::Upload,
    )
    .await
    .expect_err("trait append must reject");
    assert_eq!(trait_error.status_code(), 503);
    assert!(trait_error.is_retryable());
}

#[tokio::test]
async fn planned_handover_preserves_acknowledged_events_without_replay() {
    let store = MemoryStore::new();
    let clock = Arc::new(aggbalancer_core::FakeClock::new(1_700_000_000_000));
    let dir = tempfile::tempdir().expect("tempdir");
    let plan = test_plan();
    let config = ShardManagerConfig::new(dir.path());
    let first = ring(
        1,
        &[("n1", MemberState::Active), ("n2", MemberState::Active)],
    );
    let shard = owned_shard(&first, "n1");
    let old = manager(&store, &clock, dir.path(), &config, "n1", 1, &plan);
    let new = manager(&store, &clock, dir.path(), &config, "n2", 1, &plan);
    old.apply_ring(&first).await.expect("old owner");

    let tenant = TenantId("acme".to_owned());
    let stream = StreamName("requests".to_owned());
    for index in 0..5 {
        old.append(
            &tenant,
            &stream,
            shard,
            &[event(1_000 + index, &format!("e{index}"), "alpha", 10)],
            AckMode::Upload,
        )
        .await
        .expect("append before handover");
    }
    let before = old.query(VIEW, shard, 0, WINDOW_MS).await.expect("query");
    assert_eq!(query_count(&before, "alpha"), 5);

    let second = ring(
        2,
        &[("n1", MemberState::Draining), ("n2", MemberState::Active)],
    );
    old.apply_ring(&second).await.expect("handover");
    assert_eq!(old.shard_state(shard), Some(ShardState::Stopped));

    new.apply_ring(&second).await.expect("new owner");
    assert_eq!(new.shard_state(shard), Some(ShardState::Serving));
    let report = new.recovery_report(shard).await.expect("recovery report");
    assert_eq!(
        report.records_replayed, 0,
        "planned handover must replay nothing"
    );
    assert!(report.snapshot_used);

    let after = new.query(VIEW, shard, 0, WINDOW_MS).await.expect("query");
    assert_eq!(query_count(&after, "alpha"), 5);
}

#[tokio::test]
async fn crash_takeover_recovers_snapshot_and_tail_like_a_clean_replay() {
    let store = MemoryStore::new();
    let clock = Arc::new(aggbalancer_core::FakeClock::new(1_700_000_000_000));
    let dir = tempfile::tempdir().expect("tempdir");
    let plan = test_plan();
    let config = ShardManagerConfig::new(dir.path()).with_snapshot_limits(u64::MAX, 0);
    let first = ring(
        1,
        &[("n1", MemberState::Active), ("n2", MemberState::Active)],
    );
    let shard = owned_shard(&first, "n1");
    let old = manager(&store, &clock, dir.path(), &config, "n1", 1, &plan);
    old.apply_ring(&first).await.expect("old owner");

    let tenant = TenantId("acme".to_owned());
    let stream = StreamName("requests".to_owned());
    let mut all_events = Vec::new();
    for index in 0..3 {
        let event = event(1_000 + index, &format!("s{index}"), "alpha", 10);
        old.append(
            &tenant,
            &stream,
            shard,
            std::slice::from_ref(&event),
            AckMode::Upload,
        )
        .await
        .expect("pre-snapshot append");
        all_events.push(event);
    }
    old.tick(0).await.expect("snapshot tick");
    let snapshotted = old.manifests().read(shard).await.expect("manifest");
    let pointer = snapshotted.snapshot.expect("snapshot committed");
    assert_eq!(pointer.covered_seq, 3);

    for index in 0..4 {
        let event = event(2_000 + index, &format!("t{index}"), "alpha", 10);
        old.append(
            &tenant,
            &stream,
            shard,
            std::slice::from_ref(&event),
            AckMode::Upload,
        )
        .await
        .expect("tail append");
        all_events.push(event);
    }

    // Make the old owner's lease visibly stale.
    let store_arc: Arc<dyn ObjectStore> = Arc::new(store.clone());
    let leases = LeaseStore::new(store_arc, clock.clone());
    leases
        .create(&node("n1"), "n1:8080", Incarnation(1))
        .await
        .expect("lease");
    clock.advance(20_000);

    let second = ring(
        2,
        &[("n1", MemberState::Draining), ("n2", MemberState::Active)],
    );
    let new_config = config
        .clone()
        .with_recovery_config(aggbalancer_shard::RecoveryConfig::new(16, 16 * 1024 * 1024));
    let new = manager(&store, &clock, dir.path(), &new_config, "n2", 2, &plan);
    new.apply_ring(&second).await.expect("takeover");
    assert_eq!(new.shard_state(shard), Some(ShardState::Serving));

    let report = new.recovery_report(shard).await.expect("recovery report");
    assert!(report.snapshot_used);
    assert_eq!(report.snapshot_covered_seq, Some(3));
    assert_eq!(report.records_replayed, 4);
    assert!(report.records_replayed <= 16, "replay within budget");

    let recovered = new
        .engine_snapshot_state(shard)
        .await
        .expect("recovered state");
    let clean = clean_engine(&plan, &all_events).snapshot_state();
    assert_eq!(recovered, clean, "takeover state equals a clean replay");

    let rows = new.query(VIEW, shard, 0, WINDOW_MS).await.expect("query");
    assert_eq!(query_count(&rows, "alpha"), 7);
}

#[tokio::test]
async fn stale_owner_is_sealed_and_reports_a_stale_lease() {
    let store = MemoryStore::new();
    let clock = Arc::new(aggbalancer_core::FakeClock::new(1_700_000_000_000));
    let dir = tempfile::tempdir().expect("tempdir");
    let plan = test_plan();
    let config = ShardManagerConfig::new(dir.path());
    let first = ring(
        1,
        &[("n1", MemberState::Active), ("n2", MemberState::Active)],
    );
    let shard = owned_shard(&first, "n1");
    let old = manager(&store, &clock, dir.path(), &config, "n1", 1, &plan);
    old.apply_ring(&first).await.expect("old owner");
    old.append(
        &TenantId("acme".to_owned()),
        &StreamName("requests".to_owned()),
        shard,
        &[event(1_000, "old", "alpha", 10)],
        AckMode::Upload,
    )
    .await
    .expect("old append");

    let store_arc: Arc<dyn ObjectStore> = Arc::new(store.clone());
    LeaseStore::new(store_arc, clock.clone())
        .create(&node("n1"), "n1:8080", Incarnation(1))
        .await
        .expect("old lease");
    clock.advance(20_000);

    let second = ring(
        2,
        &[("n1", MemberState::Draining), ("n2", MemberState::Active)],
    );
    let new = manager(&store, &clock, dir.path(), &config, "n2", 2, &plan);
    new.apply_ring(&second).await.expect("takeover");
    let status = new.status(shard).await.expect("status");
    let recovery = status.recovery.expect("recovery stats");
    assert!(recovery.stale_owner, "stale lease must be detected");
    assert!(recovery.seal_seq.is_some(), "previous WAL must be sealed");
}

#[tokio::test]
async fn zombie_former_owner_is_fenced_and_stops_acknowledging() {
    let store = MemoryStore::new();
    let clock = Arc::new(aggbalancer_core::FakeClock::new(1_700_000_000_000));
    let dir = tempfile::tempdir().expect("tempdir");
    let plan = test_plan();
    let config = ShardManagerConfig::new(dir.path());
    let first = ring(
        1,
        &[("n1", MemberState::Active), ("n2", MemberState::Active)],
    );
    let shard = owned_shard(&first, "n1");
    let old = manager(&store, &clock, dir.path(), &config, "n1", 1, &plan);
    let new = manager(&store, &clock, dir.path(), &config, "n2", 2, &plan);
    old.apply_ring(&first).await.expect("old owner");
    old.append(
        &TenantId("acme".to_owned()),
        &StreamName("requests".to_owned()),
        shard,
        &[event(1_000, "a", "alpha", 10)],
        AckMode::Upload,
    )
    .await
    .expect("old append");

    let second = ring(
        2,
        &[("n1", MemberState::Draining), ("n2", MemberState::Active)],
    );
    // The old owner never sees the new ring document; it wakes up as a zombie.
    new.apply_ring(&second).await.expect("takeover");

    let error = old
        .append(
            &TenantId("acme".to_owned()),
            &StreamName("requests".to_owned()),
            shard,
            &[event(2_000, "b", "alpha", 10)],
            AckMode::Upload,
        )
        .await
        .expect_err("zombie must not acknowledge");
    assert!(error.is_fenced(), "expected fenced, got {error:?}");
    assert_eq!(old.shard_state(shard), Some(ShardState::Fenced));

    let again = old
        .append(
            &TenantId("acme".to_owned()),
            &StreamName("requests".to_owned()),
            shard,
            &[event(3_000, "c", "alpha", 10)],
            AckMode::Upload,
        )
        .await;
    assert!(again.is_err(), "fenced shard stays closed");
    assert_eq!(old.shard_state(shard), Some(ShardState::Fenced));

    new.append(
        &TenantId("acme".to_owned()),
        &StreamName("requests".to_owned()),
        shard,
        &[event(4_000, "d", "alpha", 10)],
        AckMode::Upload,
    )
    .await
    .expect("new owner serves");
}

#[tokio::test]
async fn snapshot_cadence_follows_the_policy_and_skips_unchanged_shards() {
    let store = MemoryStore::new();
    let clock = Arc::new(aggbalancer_core::FakeClock::new(1_700_000_000_000));
    let dir = tempfile::tempdir().expect("tempdir");
    let plan = test_plan();
    let config = ShardManagerConfig::new(dir.path()).with_snapshot_limits(1_000_000, 1_000);
    let document = ring(
        1,
        &[("n1", MemberState::Active), ("n2", MemberState::Active)],
    );
    let shard = owned_shard(&document, "n1");
    let manager = manager(&store, &clock, dir.path(), &config, "n1", 1, &plan);
    manager.apply_ring(&document).await.expect("assign");
    manager
        .append(
            &TenantId("acme".to_owned()),
            &StreamName("requests".to_owned()),
            shard,
            &[event(1_000, "a", "alpha", 10)],
            AckMode::Upload,
        )
        .await
        .expect("append");

    let early = manager.tick(500).await.expect("early tick");
    assert_eq!(early.snapshots, 0);
    assert!(
        manager
            .manifests()
            .read(shard)
            .await
            .expect("manifest")
            .snapshot
            .is_none()
    );

    let due = manager.tick(1_000).await.expect("due tick");
    assert_eq!(due.snapshots, 1);
    let committed = manager.manifests().read(shard).await.expect("manifest");
    let pointer = committed.snapshot.expect("snapshot");
    assert_eq!(pointer.covered_seq, 1);

    let unchanged = manager.tick(2_000).await.expect("unchanged tick");
    assert_eq!(unchanged.snapshots, 0, "unchanged shard is not snapshotted");
}

#[tokio::test]
async fn query_merges_recovered_open_rows_with_closed_windows() {
    let store = MemoryStore::new();
    let clock = Arc::new(aggbalancer_core::FakeClock::new(1_700_000_000_000));
    let dir = tempfile::tempdir().expect("tempdir");
    let plan = test_plan();
    let config = ShardManagerConfig::new(dir.path());
    let first = ring(
        1,
        &[("n1", MemberState::Active), ("n2", MemberState::Active)],
    );
    let shard = owned_shard(&first, "n1");
    let old = manager(&store, &clock, dir.path(), &config, "n1", 1, &plan);
    let new = manager(&store, &clock, dir.path(), &config, "n2", 1, &plan);
    old.apply_ring(&first).await.expect("old owner");

    let tenant = TenantId("acme".to_owned());
    let stream = StreamName("requests".to_owned());
    old.append(
        &tenant,
        &stream,
        shard,
        &[event(1_000, "closed", "alpha", 10)],
        AckMode::Upload,
    )
    .await
    .expect("open first window");
    // The watermark advances past 60s, closing window 0 and opening 60s.
    old.append(
        &tenant,
        &stream,
        shard,
        &[event(70_000, "open", "alpha", 20)],
        AckMode::Upload,
    )
    .await
    .expect("close first window");

    let before = old.query(VIEW, shard, 0, 120_000).await.expect("query");
    assert_eq!(before.len(), 2);

    let second = ring(
        2,
        &[("n1", MemberState::Draining), ("n2", MemberState::Active)],
    );
    old.apply_ring(&second).await.expect("handover");
    new.apply_ring(&second).await.expect("new owner");

    let after = new.query(VIEW, shard, 0, 120_000).await.expect("query");
    let windows: Vec<Option<i64>> = after.iter().map(|row| row.window_start).collect();
    assert_eq!(windows, vec![Some(0), Some(60_000)]);
    assert_eq!(query_count(&after, "alpha"), 1);
    // The closed window came from results; the 60s window is live engine state.
    assert_eq!(
        after[0].get("total"),
        Some(&Value::Int(10)),
        "closed window result survived recovery"
    );
    assert_eq!(
        after[1].get("total"),
        Some(&Value::Int(20)),
        "open window came from the recovered engine"
    );
}

#[tokio::test]
async fn concurrent_appends_are_serialized_without_losing_acknowledged_events() {
    let store = MemoryStore::new();
    let clock = Arc::new(aggbalancer_core::FakeClock::new(1_700_000_000_000));
    let dir = tempfile::tempdir().expect("tempdir");
    let plan = test_plan();
    let config = ShardManagerConfig::new(dir.path());
    let document = ring(
        1,
        &[("n1", MemberState::Active), ("n2", MemberState::Active)],
    );
    let shard = owned_shard(&document, "n1");
    let manager = Arc::new(manager(&store, &clock, dir.path(), &config, "n1", 1, &plan));
    manager.apply_ring(&document).await.expect("assign");

    let mut handles = Vec::new();
    for index in 0..24 {
        let manager = Arc::clone(&manager);
        handles.push(tokio::spawn(async move {
            manager
                .append(
                    &TenantId("acme".to_owned()),
                    &StreamName("requests".to_owned()),
                    shard,
                    &[event(1_000 + index, &format!("c{index}"), "alpha", 10)],
                    AckMode::Upload,
                )
                .await
        }));
    }
    for handle in handles {
        handle
            .await
            .expect("task")
            .expect("every acknowledged append succeeded");
    }

    let rows = manager
        .query(VIEW, shard, 0, WINDOW_MS)
        .await
        .expect("query");
    assert_eq!(query_count(&rows, "alpha"), 24);
}

#[tokio::test]
async fn transitions_are_observable_and_terminal_states_are_stable() {
    let store = MemoryStore::new();
    let clock = Arc::new(aggbalancer_core::FakeClock::new(1_700_000_000_000));
    let dir = tempfile::tempdir().expect("tempdir");
    let plan = test_plan();
    let config = ShardManagerConfig::new(dir.path());
    let first = ring(
        1,
        &[("n1", MemberState::Active), ("n2", MemberState::Active)],
    );
    let shard = owned_shard(&first, "n1");
    let manager = manager(&store, &clock, dir.path(), &config, "n1", 1, &plan);
    assert_eq!(manager.shard_state(shard), None);
    manager.apply_ring(&first).await.expect("assign");

    let serving = manager.status(shard).await.expect("status");
    assert_eq!(serving.state, ShardState::Serving);
    assert!(serving.history.contains(&ShardState::Starting));
    assert!(serving.history.contains(&ShardState::Recovering));
    assert!(serving.history.contains(&ShardState::Serving));
    let serving_count = manager.shard_ids().len();
    assert_eq!(
        manager.state_counts().get(&ShardState::Serving),
        Some(&serving_count)
    );

    let second = ring(
        2,
        &[("n1", MemberState::Draining), ("n2", MemberState::Active)],
    );
    manager.apply_ring(&second).await.expect("handover");
    let stopped = manager.status(shard).await.expect("status");
    assert_eq!(stopped.state, ShardState::Stopped);
    assert!(stopped.history.contains(&ShardState::Draining));
    assert_eq!(stopped.history.last(), Some(&ShardState::Stopped));
    let history_len = stopped.history.len();

    // Applying the same released ring and ticking must not move the terminal
    // state again.
    manager.apply_ring(&second).await.expect("same ring");
    manager.tick(10_000).await.expect("tick");
    let stable = manager.status(shard).await.expect("status");
    assert_eq!(stable.state, ShardState::Stopped);
    assert_eq!(stable.history.len(), history_len);
    assert_eq!(
        manager.state_counts().get(&ShardState::Stopped),
        Some(&serving_count)
    );
}

#[tokio::test]
async fn corrupt_snapshot_is_a_typed_error_without_panicking() {
    let store = MemoryStore::new();
    let clock = Arc::new(aggbalancer_core::FakeClock::new(1_700_000_000_000));
    let dir = tempfile::tempdir().expect("tempdir");
    let plan = test_plan();
    let config = ShardManagerConfig::new(dir.path());
    let shard: ShardId = 0;

    // A dead previous owner left a manifest pointing at a snapshot whose bytes
    // are not a valid AGGSNP1 container.
    let manifests = ManifestStore::new(store.clone());
    let claimed = manifests
        .claim(shard, node("dead"), Incarnation(9))
        .await
        .expect("old claim");
    let key = format!("shards/{shard}/snap/{}-0", claimed.epoch);
    store
        .put(&key, b"this is not a snapshot".to_vec())
        .await
        .expect("corrupt blob");
    manifests
        .commit_snapshot(
            shard,
            node("dead"),
            Incarnation(9),
            claimed.epoch,
            SnapshotPointer {
                key,
                covered_seq: 0,
                covered_offset: 0,
            },
        )
        .await
        .expect("old snapshot commit");

    let mut document = RingDocument::new(1);
    document.version = Epoch(1);
    document.members = vec![Member {
        id: node("n1"),
        address: "n1:8080".to_owned(),
        weight: 1.0,
        state: MemberState::Active,
        incarnation: Incarnation(1),
    }];
    let manager = manager(&store, &clock, dir.path(), &config, "n1", 1, &plan);
    let error = manager
        .apply_ring(&document)
        .await
        .expect_err("corrupt snapshot must fail recovery");
    assert!(
        matches!(
            error,
            ShardError::Snapshot(SnapshotError::BadMagic | SnapshotError::Truncated { .. })
        ),
        "expected a typed snapshot decode error, got {error:?}"
    );
    assert_eq!(manager.shard_state(shard), Some(ShardState::Stopped));
}
