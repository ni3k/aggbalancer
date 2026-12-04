//! Load reporter and controller/balancer integration tests.
//!
//! The reporter and hook are called directly with a fake monotonic clock; the
//! only tokio time used is the controller-task shutdown test, which waits on a
//! signal rather than sleeping.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use aggbalancer_balancer::{
    Balancer, BalancerSettings, LoadMetric, LoadReport, LoadStore, ShardLoad,
};
use aggbalancer_coord::{BalancerContext, BalancerHook, Controller, RingStore};
use aggbalancer_core::{
    AckMode, BalancerConfig, FakeClock, Incarnation, Member, MemberState, NodeId, RingDocument,
    ShardId, StreamName, TenantId,
};
use aggbalancer_metrics::Metrics;
use aggbalancer_objstore::MemoryStore;
use aggbalancer_placement::RendezvousPlacement;
use aggbalancerd::{
    BalancerAdapter, BalancerMetrics, Config, LOAD_REPORT_INTERVAL_MS, LoadReporter, RunningNode,
    SharedStore, StoreSpec, build_load_report,
};
use tempfile::{Builder, TempDir};

fn temp_dir() -> TempDir {
    Builder::new()
        .prefix("aggbalancerd-load-test-")
        .tempdir()
        .expect("create temporary directory")
}

fn node(id: &str) -> NodeId {
    NodeId(id.to_owned())
}

fn test_config(temp: &TempDir) -> Config {
    Config {
        node_id: node("n1"),
        bind: "127.0.0.1:0".parse().expect("socket address"),
        store: StoreSpec::Memory,
        init: true,
        shard_count: 8,
        wal_dir: temp.path().join("wal"),
        controller: false,
        tenant: "demo".to_owned(),
        stream: "events".to_owned(),
        view: "events_count".to_owned(),
        incarnation: Some(7),
    }
}

fn member(id: &str) -> Member {
    Member {
        id: node(id),
        address: format!("{id}:8080"),
        weight: 1.0,
        state: MemberState::Active,
        incarnation: Incarnation(1),
    }
}

/// Two unit-weight nodes with most shards forced onto n1 by overrides.
fn skewed_ring() -> RingDocument {
    let mut ring = RingDocument::new(8);
    ring.version = aggbalancer_core::Epoch(0);
    ring.members = vec![member("n1"), member("n2")];
    ring.balancer = BalancerConfig {
        max_moves_per_minute: 100,
        shard_cooldown_secs: 0,
        imbalance_tolerance: 0.15,
    };
    for shard in 0..7 {
        ring.overrides.insert(shard, node("n1"));
    }
    ring.overrides.insert(7, node("n2"));
    ring
}

/// Build one report per active node, charging every shard's cost to its
/// placement owner. This matches what the nodes would report after the previous
/// overrides took effect.
fn reports_for(ring: &RingDocument, cost: f64) -> Vec<LoadReport> {
    let assignment = RendezvousPlacement.assign(ring).expect("placement");
    let mut by_node: BTreeMap<NodeId, BTreeMap<ShardId, ShardLoad>> = BTreeMap::new();
    for member in &ring.members {
        if member.state == MemberState::Active {
            by_node.entry(member.id.clone()).or_default();
        }
    }
    for shard in 0..ring.shard_count {
        let owner = &assignment[shard as usize];
        by_node.get_mut(owner).expect("owner is active").insert(
            shard,
            ShardLoad {
                events_per_s: cost,
                ..ShardLoad::default()
            },
        );
    }
    by_node
        .into_iter()
        .map(|(node, shards)| LoadReport {
            node,
            incarnation: Incarnation(1),
            window_ms: LOAD_REPORT_INTERVAL_MS,
            shards,
        })
        .collect()
}

async fn write_reports(store: &SharedStore, ring: &RingDocument, cost: f64) {
    let loads = LoadStore::new(store.arc());
    for report in reports_for(ring, cost) {
        loads.write(&report).await.expect("write report");
    }
}

fn hook(
    store: &SharedStore,
    clock: Arc<FakeClock>,
    metrics: Metrics,
    balancer_metrics: BalancerMetrics,
) -> BalancerAdapter {
    let balancer = Balancer::with_settings(BalancerSettings {
        load_metric: LoadMetric::EventsPerSecond,
        ..BalancerSettings::default()
    })
    .expect("balancer settings");
    BalancerAdapter::new_with_balancer(balancer, store.arc(), clock, metrics, balancer_metrics)
}

#[tokio::test]
async fn reporter_writes_rates_and_handles_the_first_interval() {
    let temp = temp_dir();
    let store = SharedStore::new(MemoryStore::new());
    let mut running = RunningNode::start_with_store(test_config(&temp), store.clone())
        .await
        .expect("start node");

    let loads = LoadStore::with_alpha(store.arc(), 1.0).expect("alpha");
    let mut reporter = LoadReporter::new(
        node("n1"),
        running.incarnation(),
        loads.clone(),
        LOAD_REPORT_INTERVAL_MS,
    );

    // First interval: no baseline, so it publishes zero rates and establishes
    // the snapshot without reading lifetime totals as an interval spike.
    let first = reporter
        .report(running.manager().as_ref(), 10_000)
        .await
        .expect("first report");
    assert_eq!(first.window_ms, LOAD_REPORT_INTERVAL_MS);
    assert_eq!(first.node, node("n1"));
    assert_eq!(first.incarnation, running.incarnation());
    assert!(first.shards.values().all(|load| load.events_per_s == 0.0));
    assert_eq!(loads.read(&node("n1")).await.expect("read").unwrap(), first);

    let payloads = [
        r#"{"ts":1000,"route":"a"}"#,
        r#"{"ts":2000,"route":"b"}"#,
        r#"{"ts":3000,"route":"c"}"#,
    ];
    let events: Vec<_> = payloads
        .iter()
        .map(|payload| {
            aggbalancer_ingest::IngestEvent::new(1_000, None, payload.as_bytes().to_vec())
        })
        .collect();
    let expected_bytes: u64 = events.iter().map(|event| event.payload.len() as u64).sum();
    running
        .manager()
        .append(
            &TenantId("demo".to_owned()),
            &StreamName("events".to_owned()),
            0,
            &events,
            AckMode::Fsync,
        )
        .await
        .expect("append events");

    let second = reporter
        .report(running.manager().as_ref(), 20_000)
        .await
        .expect("second report");
    let load = second.shards.get(&0).expect("shard 0 reported");
    assert!(
        (load.events_per_s - 0.3).abs() < 1e-9,
        "expected 3 events / 10s, got {load:?}"
    );
    assert!(
        (load.bytes_per_s - expected_bytes as f64 / 10.0).abs() < 1e-9,
        "expected {expected_bytes} bytes / 10s, got {load:?}"
    );
    assert!(
        load.state_bytes > 0,
        "state size should be populated: {load:?}"
    );
    assert_eq!(load.upload_lag_ms, 0);
    assert!(second.shards.values().all(|load| {
        load.events_per_s.is_finite()
            && load.events_per_s >= 0.0
            && load.bytes_per_s.is_finite()
            && load.bytes_per_s >= 0.0
    }));

    let stored = loads
        .read(&node("n1"))
        .await
        .expect("read report")
        .expect("report exists");
    assert_eq!(stored, second);

    // The pure builder also accepts no previous snapshot without panicking.
    let empty = build_load_report(
        &node("n1"),
        running.incarnation(),
        &BTreeMap::new(),
        None,
        0,
    );
    assert!(empty.shards.is_empty());
    assert_eq!(empty.window_ms, 1);

    running.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn controller_reconcile_moves_shards_then_stops_and_respects_frozen() {
    let store = SharedStore::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_700_000_000_000));
    let ring = skewed_ring();
    RingStore::new(store.arc())
        .create(ring.clone())
        .await
        .expect("create ring");
    write_reports(&store, &ring, 1.0).await;

    let metrics = Metrics::new();
    let balancer_metrics = BalancerMetrics::new();
    let adapter = hook(&store, clock.clone(), metrics, balancer_metrics.clone());
    let mut controller = Controller::with_hook(
        store.arc(),
        clock.clone(),
        node("n1"),
        "n1:8080",
        Incarnation(1),
        adapter,
    );

    let first = controller.tick().await.expect("first reconcile");
    assert!(first.is_leader);
    assert!(
        balancer_metrics.moves_proposed() > 0,
        "the skewed ring must propose at least one move"
    );
    let after_first = RingStore::new(store.arc())
        .load()
        .await
        .expect("load ring")
        .expect("ring")
        .document;
    assert!(
        !after_first.overrides.is_empty(),
        "the controller must apply the balancer overrides"
    );
    assert!(
        after_first.version.0 > ring.version.0,
        "applying a decision must advance the ring version"
    );

    // Convergence: reports now describe the ring the controller just wrote.
    write_reports(&store, &after_first, 1.0).await;
    clock.advance(60_000);
    controller.tick().await.expect("second reconcile");
    let after_second = RingStore::new(store.arc())
        .load()
        .await
        .expect("load ring")
        .expect("ring")
        .document;
    assert_eq!(
        after_second.version, after_first.version,
        "a balanced ring must not produce another move or ring write"
    );
    assert_eq!(after_second.overrides, after_first.overrides);

    // Frozen shards are never proposed, even when they live on the hot node.
    let mut frozen = skewed_ring();
    frozen.frozen_shards.extend([0, 1]);
    write_reports(&store, &frozen, 1.0).await;
    let frozen_adapter = hook(
        &store,
        clock.clone(),
        Metrics::new(),
        BalancerMetrics::new(),
    );
    let decision = frozen_adapter
        .balance(BalancerContext {
            ring: frozen,
            marked_dead: Vec::new(),
            removed: Vec::new(),
        })
        .await
        .expect("hook")
        .expect("moves");
    match decision {
        aggbalancer_coord::BalancerChange::Overrides(overrides) => {
            assert!(!overrides.contains_key(&0), "shard 0 is frozen");
            assert!(!overrides.contains_key(&1), "shard 1 is frozen");
            assert!(!overrides.is_empty());
        }
        other => panic!("expected overrides, got {other:?}"),
    }
}

#[tokio::test]
async fn controller_shutdown_with_the_balancer_task_still_works() {
    let temp = temp_dir();
    let store = SharedStore::new(MemoryStore::new());
    let mut config = test_config(&temp);
    config.controller = true;
    let mut running = RunningNode::start_with_store(config, store)
        .await
        .expect("start controller node");

    tokio::time::timeout(Duration::from_secs(5), running.shutdown())
        .await
        .expect("shutdown must not hang")
        .expect("shutdown");
    assert!(running.is_shutdown());
}
