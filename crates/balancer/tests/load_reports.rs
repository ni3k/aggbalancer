//! Tests for the load-report object format and EWMA smoothing.

use std::collections::BTreeMap;
use std::sync::Arc;

use aggbalancer_balancer::{BalancerError, LoadReport, LoadStore, ShardLoad, load_key};
use aggbalancer_core::{Incarnation, NodeId, ObjectStore};
use aggbalancer_objstore::MemoryStore;

fn node(id: &str) -> NodeId {
    NodeId(id.to_owned())
}

fn shard_load(events: f64, cpu: f64, state: u64, lag: u64) -> ShardLoad {
    ShardLoad {
        events_per_s: events,
        bytes_per_s: events * 100.0,
        cpu_s_per_s: cpu,
        state_bytes: state,
        upload_lag_ms: lag,
    }
}

fn report(incarnation: u64, shards: &[(u32, ShardLoad)]) -> LoadReport {
    LoadReport {
        node: node("n3"),
        incarnation: Incarnation(incarnation),
        window_ms: 10_000,
        shards: shards.iter().cloned().collect(),
    }
}

fn approx(left: f64, right: f64) {
    assert!((left - right).abs() < 1e-12, "expected {right}, got {left}");
}

#[test]
fn report_serializes_the_documented_shape() {
    let report = report(7, &[(17, shard_load(1200.0, 0.02, 1_048_576, 40))]);

    let value = serde_json::to_value(&report).expect("serialize");
    assert_eq!(value["node"], "n3");
    assert_eq!(value["incarnation"], 7);
    assert_eq!(value["window_ms"], 10_000);
    assert_eq!(value["shards"]["17"]["events_per_s"], 1200.0);
    assert_eq!(value["shards"]["17"]["bytes_per_s"], 120_000.0);
    assert_eq!(value["shards"]["17"]["state_bytes"], 1_048_576);

    let round_trip: LoadReport = serde_json::from_value(value).expect("deserialize");
    assert_eq!(round_trip, report);
}

#[test]
fn ewma_smoothing_is_deterministic_and_smooths_every_metric() {
    let previous = report(1, &[(0, shard_load(100.0, 0.4, 1_000, 100))]);
    let current = report(1, &[(0, shard_load(300.0, 0.8, 3_000, 300))]);

    let smoothed = current.smooth(Some(&previous), 0.25).expect("smooth");
    let load = smoothed.shards.get(&0).expect("shard");

    approx(load.events_per_s, 150.0);
    approx(load.bytes_per_s, 15_000.0);
    approx(load.cpu_s_per_s, 0.5);
    assert_eq!(load.state_bytes, 1_500);
    assert_eq!(load.upload_lag_ms, 150);

    // Same inputs, same output, regardless of how many times it is computed.
    for _ in 0..5 {
        assert_eq!(
            current.smooth(Some(&previous), 0.25).expect("smooth"),
            smoothed
        );
    }
}

#[test]
fn smoothing_starts_new_shards_and_incarnations_fresh_and_drops_departed_shards() {
    let previous = report(
        1,
        &[
            (0, shard_load(100.0, 0.4, 1_000, 100)),
            (2, shard_load(50.0, 0.1, 100, 10)),
        ],
    );
    let current = report(
        1,
        &[
            (0, shard_load(300.0, 0.8, 3_000, 300)),
            (1, shard_load(10.0, 0.05, 200, 20)),
        ],
    );

    let smoothed = current.smooth(Some(&previous), 0.5).expect("smooth");
    assert_eq!(smoothed.shards.get(&1), current.shards.get(&1));
    assert!(!smoothed.shards.contains_key(&2));
    approx(smoothed.shards[&0].events_per_s, 200.0);

    let restarted = report(2, &[(0, shard_load(999.0, 9.0, 9_999, 999))]);
    assert_eq!(
        restarted.smooth(Some(&previous), 0.25).expect("smooth"),
        restarted
    );
}

#[test]
fn invalid_alpha_and_values_are_typed_errors() {
    let previous = report(1, &[(0, shard_load(1.0, 0.1, 1, 1))]);
    let current = report(1, &[(0, shard_load(2.0, 0.2, 2, 2))]);

    for alpha in [0.0, -0.5, 1.5, f64::NAN, f64::INFINITY] {
        assert!(matches!(
            current.smooth(Some(&previous), alpha),
            Err(BalancerError::Config(_))
        ));
    }

    let mut invalid = current.clone();
    invalid.shards.get_mut(&0).unwrap().events_per_s = f64::NAN;
    assert!(matches!(
        invalid.smooth(Some(&previous), 0.5),
        Err(BalancerError::InvalidLoadValue { .. })
    ));

    let mut zero_window = current.clone();
    zero_window.window_ms = 0;
    assert!(matches!(
        zero_window.smooth(None, 0.5),
        Err(BalancerError::InvalidLoadReport { .. })
    ));
}

#[tokio::test]
async fn missing_report_is_none_and_required_report_is_a_typed_error() {
    let store = Arc::new(MemoryStore::new());
    let loads = LoadStore::new(store);

    assert!(loads.read(&node("n1")).await.expect("read").is_none());
    assert!(matches!(
        loads.read_required(&node("n1")).await,
        Err(BalancerError::MissingLoadReport { .. })
    ));
}

#[tokio::test]
async fn malformed_and_semantically_invalid_reports_are_typed_errors() {
    let store = Arc::new(MemoryStore::new());
    let loads = LoadStore::new(store.clone());

    store
        .put(&load_key(&node("n1")), b"{ this is not json".to_vec())
        .await
        .expect("put malformed");
    match loads.read(&node("n1")).await {
        Err(BalancerError::MalformedLoadReport { key, .. }) => {
            assert_eq!(key, "nodes/n1/load");
        }
        other => panic!("expected malformed report error, got {other:?}"),
    }

    let zero_window = LoadReport {
        node: node("n2"),
        incarnation: Incarnation(1),
        window_ms: 0,
        shards: BTreeMap::new(),
    };
    let body = serde_json::to_vec(&zero_window).expect("serialize");
    store
        .put(&load_key(&node("n2")), body)
        .await
        .expect("put zero window");
    assert!(matches!(
        loads.read(&node("n2")).await,
        Err(BalancerError::InvalidLoadReport { .. })
    ));
}

#[tokio::test]
async fn list_returns_all_reports_and_lenient_listing_skips_bad_objects() {
    let store = Arc::new(MemoryStore::new());
    let loads = LoadStore::new(store.clone());

    loads
        .write(&LoadReport {
            node: node("n0"),
            incarnation: Incarnation(1),
            window_ms: 10_000,
            shards: BTreeMap::from([(0, shard_load(10.0, 0.1, 100, 5))]),
        })
        .await
        .expect("write n0");
    loads
        .write(&LoadReport {
            node: node("n1"),
            incarnation: Incarnation(2),
            window_ms: 10_000,
            shards: BTreeMap::new(),
        })
        .await
        .expect("write n1");
    store
        .put(&load_key(&node("n2")), b"not json".to_vec())
        .await
        .expect("put malformed");

    let reports = loads.list().await;
    assert!(matches!(
        reports,
        Err(BalancerError::MalformedLoadReport { .. })
    ));

    let listing = loads.list_lenient().await.expect("lenient list");
    assert_eq!(listing.reports.len(), 2);
    assert_eq!(listing.skipped.len(), 1);
    assert_eq!(listing.skipped[0].key, "nodes/n2/load");
    assert_eq!(listing.reports[0].node, node("n0"));
    assert_eq!(listing.reports[1].node, node("n1"));
}

#[tokio::test]
async fn write_smoothed_reads_previous_and_persists_the_result() {
    let store = Arc::new(MemoryStore::new());
    let loads = LoadStore::with_alpha(store.clone(), 0.25).expect("alpha");
    assert_eq!(loads.alpha(), 0.25);

    let previous = report(1, &[(0, shard_load(100.0, 0.4, 1_000, 100))]);
    let current = report(1, &[(0, shard_load(300.0, 0.8, 3_000, 300))]);
    loads.write(&previous).await.expect("write previous");

    let stored = loads.write_smoothed(current).await.expect("smoothed write");
    approx(stored.shards[&0].events_per_s, 150.0);
    assert_eq!(stored.shards[&0].state_bytes, 1_500);

    let read_back = loads.read(&node("n3")).await.expect("read").expect("some");
    assert_eq!(read_back, stored);
    assert_eq!(loads.alpha(), 0.25);
}
