//! In-process integration tests for the daemon.
//!
//! No listening socket and no sleeps: the HTTP application is exercised with
//! `tower::ServiceExt::oneshot`, and background loops are stopped through the
//! same watch channel used in production.

use std::sync::Arc;

use aggbalancer_coord::{LeaseStore, RingStore, lease_key};
use aggbalancer_core::{
    AckMode, Incarnation, Member, MemberState, NodeId, ObjectStore, RingDocument, Rule, RuleMatch,
    StreamName, SystemClock, TenantId,
};
use aggbalancer_objstore::MemoryStore;
use aggbalancerd::{Config, ConfigError, DaemonError, RunningNode, SharedStore, StoreSpec};
use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode, header};
use http_body_util::BodyExt;
use tempfile::{Builder, TempDir};
use tower::ServiceExt;

fn temp_dir() -> TempDir {
    Builder::new()
        .prefix("aggbalancerd-test-")
        .tempdir()
        .expect("create temporary directory")
}

fn test_config(temp: &TempDir) -> Config {
    Config {
        node_id: NodeId::from("n1"),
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

async fn start_node() -> (TempDir, SharedStore, RunningNode) {
    let temp = temp_dir();
    let store = SharedStore::new(MemoryStore::new());
    let node = RunningNode::start_with_store(test_config(&temp), store.clone())
        .await
        .expect("start node");
    (temp, store, node)
}

async fn send(app: Router, method: Method, uri: &str, body: &str) -> (StatusCode, Vec<u8>) {
    let request = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::CONTENT_TYPE, "application/x-ndjson")
        .body(Body::from(body.to_owned()))
        .expect("build request");
    let response = app.oneshot(request).await.expect("run request");
    let status = response.status();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("collect body")
        .to_bytes();
    (status, bytes.to_vec())
}

fn metric_value(text: &str, name: &str, labels: &str) -> f64 {
    let needle = format!("{name}{labels} ");
    text.lines()
        .find_map(|line| line.strip_prefix(&needle))
        .and_then(|value| value.parse::<f64>().ok())
        .unwrap_or_else(|| panic!("metric {needle:?} missing from:\n{text}"))
}

#[tokio::test]
async fn init_bootstraps_ring_and_node_starts() {
    let (_temp, store, mut node) = start_node().await;

    let loaded = RingStore::new(store.arc())
        .load()
        .await
        .expect("read ring")
        .expect("ring exists")
        .document;
    assert_eq!(loaded.shard_count, 8);
    assert_eq!(loaded.version.0, 0);
    assert_eq!(loaded.members.len(), 1);
    let member = loaded.member(&NodeId::from("n1")).expect("member");
    assert_eq!(member.state, MemberState::Active);
    assert_eq!(member.address, "127.0.0.1:0");

    assert_eq!(node.manager().ring_version(), Some(0));
    assert_eq!(node.manager().shard_ids().len(), 8);

    let leases = LeaseStore::new(store.arc(), Arc::new(SystemClock));
    assert!(
        leases
            .read(&NodeId::from("n1"))
            .await
            .expect("read lease")
            .is_some()
    );

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn cli_init_parses_and_bootstraps_a_ring() {
    let temp = temp_dir();
    let wal_dir = temp.path().join("cli-wal");
    let config = Config::parse_from([
        "aggbalancerd".to_owned(),
        "--store".to_owned(),
        "memory".to_owned(),
        "--init".to_owned(),
        "--node-id".to_owned(),
        "n42".to_owned(),
        "--shard-count".to_owned(),
        "4".to_owned(),
        "--wal-dir".to_owned(),
        wal_dir.display().to_string(),
    ])
    .expect("parse config");

    assert!(config.init);
    assert_eq!(config.store, StoreSpec::Memory);
    assert_eq!(config.node_id, NodeId::from("n42"));
    assert_eq!(config.shard_count, 4);
    assert_eq!(config.bind, "127.0.0.1:8080".parse().expect("default bind"));

    let store = SharedStore::new(MemoryStore::new());
    let mut node = RunningNode::start_with_store(config, store.clone())
        .await
        .expect("start node");
    let ring = RingStore::new(store.arc())
        .load()
        .await
        .expect("read ring")
        .expect("ring exists")
        .document;
    assert_eq!(ring.shard_count, 4);
    assert_eq!(ring.members.len(), 1);
    assert_eq!(ring.members[0].id, NodeId::from("n42"));
    assert_eq!(node.manager().shard_ids().len(), 4);

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn local_store_survives_a_clean_restart() {
    let temp = temp_dir();
    let store_path = temp.path().join("objects");

    let mut first_config = test_config(&temp);
    first_config.store = StoreSpec::Local(store_path.clone());
    first_config.wal_dir = temp.path().join("wal-first");
    first_config.shard_count = 4;
    let mut first = RunningNode::start(first_config)
        .await
        .expect("start first node");
    assert_eq!(first.manager().shard_ids().len(), 4);
    first.shutdown().await.expect("shutdown first node");

    let mut second_config = test_config(&temp);
    second_config.store = StoreSpec::Local(store_path.clone());
    second_config.wal_dir = temp.path().join("wal-second");
    second_config.shard_count = 4;
    let mut second = RunningNode::start(second_config)
        .await
        .expect("restart against the same store");
    assert_eq!(second.manager().shard_ids().len(), 4);

    let ring = RingStore::new(second.store().arc())
        .load()
        .await
        .expect("read ring")
        .expect("ring exists")
        .document;
    assert_eq!(ring.version.0, 0);
    assert_eq!(ring.members.len(), 1);

    second.shutdown().await.expect("shutdown second node");
}

#[tokio::test]
async fn ingest_then_query_returns_closed_and_open_windows() {
    let (_temp, _store, mut node) = start_node().await;
    let app = node.router();

    let body = concat!(
        "{\"ts\":1000,\"route\":\"/a\"}\n",
        "{\"ts\":2000,\"route\":\"/b\"}\n",
        "{\"ts\":60000,\"route\":\"/a\"}\n",
    );
    let (status, response) = send(app.clone(), Method::POST, "/ingest/demo/events", body).await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "{}",
        String::from_utf8_lossy(&response)
    );
    let json: serde_json::Value = serde_json::from_slice(&response).expect("ingest JSON");
    assert_eq!(json["accepted"], 3);

    let (status, response) = send(
        app.clone(),
        Method::GET,
        "/query/events_count?tenant=demo&stream=events&from=0&to=60000",
        "",
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&response)
    );
    let json: serde_json::Value = serde_json::from_slice(&response).expect("query JSON");
    assert_eq!(json["view"], "events_count");
    let rows = json["rows"].as_array().expect("rows array");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["window_start"], 0);
    assert_eq!(rows[0]["window_end"], 60000);
    assert_eq!(rows[0]["values"]["count"], 2);

    let (status, response) = send(
        app,
        Method::GET,
        "/query/events_count?tenant=demo&stream=events&from=60000&to=120000",
        "",
    )
    .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{}",
        String::from_utf8_lossy(&response)
    );
    let json: serde_json::Value = serde_json::from_slice(&response).expect("query JSON");
    let rows = json["rows"].as_array().expect("rows array");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["window_start"], 60000);
    assert_eq!(rows[0]["values"]["count"], 1);

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn query_rejects_bad_parameters_with_json_errors() {
    let (_temp, _store, mut node) = start_node().await;
    let app = node.router();

    for (uri, expected) in [
        (
            "/query/events_count?stream=events&from=0&to=1",
            StatusCode::BAD_REQUEST,
        ),
        (
            "/query/events_count?tenant=demo&from=0&to=1",
            StatusCode::BAD_REQUEST,
        ),
        (
            "/query/events_count?tenant=demo&stream=events&from=soon&to=1",
            StatusCode::BAD_REQUEST,
        ),
        (
            "/query/events_count?tenant=demo&stream=events&from=10&to=1",
            StatusCode::BAD_REQUEST,
        ),
        (
            "/query/no_such_view?tenant=demo&stream=events&from=0&to=1",
            StatusCode::NOT_FOUND,
        ),
    ] {
        let (status, response) = send(app.clone(), Method::GET, uri, "").await;
        assert_eq!(
            status,
            expected,
            "{uri}: {}",
            String::from_utf8_lossy(&response)
        );
        let json: serde_json::Value = serde_json::from_slice(&response).expect("error JSON");
        assert!(json["error"].is_string(), "{uri}: {json}");
    }

    // A valid range with no rows is a 404 from the query service.
    let (status, response) = send(
        app,
        Method::GET,
        "/query/events_count?tenant=demo&stream=events&from=0&to=60000",
        "",
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let json: serde_json::Value = serde_json::from_slice(&response).expect("error JSON");
    assert!(json["error"].is_string());

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn metrics_and_health_return_200() {
    let (_temp, _store, mut node) = start_node().await;
    let app = node.router();

    let (status, body) = send(app.clone(), Method::GET, "/metrics", "").await;
    assert_eq!(status, StatusCode::OK);
    let text = String::from_utf8(body).expect("metrics UTF-8");
    assert!(text.contains("aggbalancer_"), "{text}");

    let (status, body) = send(app, Method::GET, "/healthz", "").await;
    assert_eq!(status, StatusCode::OK);
    let json: serde_json::Value = serde_json::from_slice(&body).expect("health JSON");
    assert_eq!(json["status"], "ok");

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn ingest_updates_prometheus_counters() {
    let (_temp, _store, mut node) = start_node().await;
    let app = node.router();

    let (_, body) = send(app.clone(), Method::GET, "/metrics", "").await;
    let before = String::from_utf8(body).expect("metrics UTF-8");
    let accepted_before = metric_value(
        &before,
        "aggbalancer_ingest_events_total",
        "{result=\"accepted\"}",
    );
    let duplicate_before = metric_value(
        &before,
        "aggbalancer_ingest_events_total",
        "{result=\"duplicate\"}",
    );
    let rejected_batches_before = metric_value(
        &before,
        "aggbalancer_ingest_batches_total",
        "{result=\"rejected\"}",
    );
    let upload_ack_before = metric_value(
        &before,
        "aggbalancer_ack_latency_seconds_count",
        "{ack=\"upload\"}",
    );

    let valid = "{\"ts\":1000,\"id\":\"metrics-a\"}\n{\"ts\":2000,\"id\":\"metrics-b\"}\n";
    let (status, response) = send(app.clone(), Method::POST, "/ingest/demo/events", valid).await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "{}",
        String::from_utf8_lossy(&response)
    );
    let json: serde_json::Value = serde_json::from_slice(&response).expect("ingest JSON");
    assert_eq!(json["accepted"], 2);

    let (_, body) = send(app.clone(), Method::GET, "/metrics", "").await;
    let after = String::from_utf8(body).expect("metrics UTF-8");
    assert!(
        metric_value(
            &after,
            "aggbalancer_ingest_events_total",
            "{result=\"accepted\"}"
        ) > accepted_before,
        "accepted events must increase:\n{after}"
    );
    assert!(
        metric_value(
            &after,
            "aggbalancer_ingest_batches_total",
            "{result=\"accepted\"}"
        ) >= 1.0,
        "an accepted batch must be recorded:\n{after}"
    );
    assert!(
        metric_value(
            &after,
            "aggbalancer_ack_latency_seconds_count",
            "{ack=\"upload\"}"
        ) > upload_ack_before,
        "the default upload ack latency must be observed:\n{after}"
    );

    // Repeating the same ids is an acknowledgement of duplicates, not a new
    // append.
    let (status, response) = send(app.clone(), Method::POST, "/ingest/demo/events", valid).await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "{}",
        String::from_utf8_lossy(&response)
    );
    let json: serde_json::Value = serde_json::from_slice(&response).expect("ingest JSON");
    assert_eq!(json["duplicate"], 2);

    let (_, body) = send(app.clone(), Method::GET, "/metrics", "").await;
    let after = String::from_utf8(body).expect("metrics UTF-8");
    assert!(
        metric_value(
            &after,
            "aggbalancer_ingest_events_total",
            "{result=\"duplicate\"}"
        ) > duplicate_before,
        "duplicate events must increase:\n{after}"
    );

    // A malformed batch is rejected before it can reach the sink.
    let malformed = "{\"ts\":1}\nnot json\n";
    let (status, _) = send(app.clone(), Method::POST, "/ingest/demo/events", malformed).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (_, body) = send(app, Method::GET, "/metrics", "").await;
    let after = String::from_utf8(body).expect("metrics UTF-8");
    assert!(
        metric_value(
            &after,
            "aggbalancer_ingest_batches_total",
            "{result=\"rejected\"}"
        ) > rejected_batches_before,
        "rejected batches must increase:\n{after}"
    );

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn fsync_stream_records_ack_latency() {
    let temp = temp_dir();
    let store = SharedStore::new(MemoryStore::new());
    let config = test_config(&temp);

    let mut document = RingDocument::new(config.shard_count);
    document.members.push(Member {
        id: config.node_id.clone(),
        address: config.bind.to_string(),
        weight: 1.0,
        state: MemberState::Active,
        incarnation: Incarnation(7),
    });
    document.rules.push(Rule {
        matcher: RuleMatch {
            tenant: Some(TenantId::from("demo")),
            stream: Some(StreamName::from("audit")),
            node: None,
        },
        ack: Some(AckMode::Fsync),
        ..Rule::default()
    });
    RingStore::new(store.arc())
        .create(document)
        .await
        .expect("create ring with fsync rule");

    let mut node = RunningNode::start_with_store(config, store)
        .await
        .expect("start node");
    let app = node.router();

    let (_, body) = send(app.clone(), Method::GET, "/metrics", "").await;
    let before = String::from_utf8(body).expect("metrics UTF-8");
    let fsync_before = metric_value(
        &before,
        "aggbalancer_ack_latency_seconds_count",
        "{ack=\"fsync\"}",
    );

    let (status, response) = send(
        app.clone(),
        Method::POST,
        "/ingest/demo/audit",
        "{\"ts\":1000,\"id\":\"fsync-1\"}\n",
    )
    .await;
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "{}",
        String::from_utf8_lossy(&response)
    );

    let (_, body) = send(app, Method::GET, "/metrics", "").await;
    let after = String::from_utf8(body).expect("metrics UTF-8");
    assert!(
        metric_value(
            &after,
            "aggbalancer_ack_latency_seconds_count",
            "{ack=\"fsync\"}"
        ) > fsync_before,
        "the fsync ack latency must be observed:\n{after}"
    );

    node.shutdown().await.expect("shutdown");
}

#[tokio::test]
async fn shutdown_removes_lease_and_is_idempotent() {
    let (_temp, store, mut node) = start_node().await;
    let node_id = node.config().node_id.clone();
    let leases = LeaseStore::new(store.arc(), Arc::new(SystemClock));

    let before = leases
        .read(&node_id)
        .await
        .expect("read lease")
        .expect("lease exists");
    assert_eq!(before.counter, 1);
    assert_eq!(before.incarnation.0, 7);
    let shards = node.manager().shard_ids();
    assert!(!shards.is_empty());

    node.shutdown().await.expect("shutdown");
    assert!(node.is_shutdown());
    for shard in shards {
        let manifest = aggbalancer_shard::ManifestStore::new(store.clone())
            .read(shard)
            .await
            .expect("read manifest");
        assert_eq!(
            manifest.state,
            aggbalancer_shard::ManifestState::Released,
            "shard {shard} was not released"
        );
    }
    assert!(
        leases.read(&node_id).await.expect("read lease").is_none(),
        "lease must be removed"
    );
    assert!(
        store
            .get(&lease_key(&node_id))
            .await
            .expect("get lease key")
            .is_none(),
        "lease object must be absent"
    );

    // A second shutdown is a no-op, not an error.
    node.shutdown().await.expect("second shutdown");
}

#[tokio::test]
async fn bad_store_config_is_typed_and_nonzero() {
    let error = Config::parse_from(["aggbalancerd", "--store", "floppy"])
        .expect_err("unknown store must fail");
    assert!(matches!(error, ConfigError::InvalidStore { .. }));
    assert_ne!(error.exit_code(), 0);

    let error = Config::parse_from(["aggbalancerd", "--shard-count", "0"])
        .expect_err("zero shards must fail");
    assert!(matches!(error, ConfigError::InvalidShardCount(0)));
    assert_ne!(error.exit_code(), 0);

    let error = Config::parse_from(["aggbalancerd", "--bind", "not-an-address"])
        .expect_err("bad bind must fail");
    assert!(matches!(error, ConfigError::InvalidBind { .. }));
    assert_ne!(error.exit_code(), 0);
}

#[cfg(not(feature = "s3"))]
#[tokio::test]
async fn s3_without_the_feature_is_a_documented_typed_stub() {
    let temp = temp_dir();
    let mut config = test_config(&temp);
    config.store = StoreSpec::S3 {
        bucket: "demo".to_owned(),
        endpoint: Some("http://127.0.0.1:9000".to_owned()),
    };

    let result = RunningNode::start(config).await;
    assert!(matches!(result, Err(DaemonError::UnsupportedStore { .. })));
}

#[tokio::test]
async fn ring_missing_without_init_is_a_typed_error() {
    let temp = temp_dir();
    let mut config = test_config(&temp);
    config.init = false;
    config.store = StoreSpec::Memory;

    let result = RunningNode::start_with_store(config, SharedStore::new(MemoryStore::new())).await;
    assert!(matches!(result, Err(DaemonError::RingMissing)));
}
