use aggbalancer_metrics::{AckKind, IngestResult, Metrics, shard_state};
use axum::{
    body::Body,
    http::{Request, StatusCode, header},
};
use http_body_util::BodyExt;
use tower::ServiceExt;

#[test]
fn render_contains_v0_metric_names_and_labels() {
    let metrics = Metrics::new();
    metrics.record_ingest(IngestResult::Accepted, 3);
    metrics.record_ingest(IngestResult::Duplicate, 1);
    metrics.record_ingest(IngestResult::Rejected, 2);
    metrics.record_batch(IngestResult::Accepted, 2);
    metrics.record_batch(IngestResult::Duplicate, 1);
    metrics.record_batch(IngestResult::Rejected, 1);
    metrics.observe_ack(AckKind::Upload, 0.004);
    metrics.observe_ack(AckKind::Fsync, 0.012);
    metrics.observe_ack(AckKind::Fsync, 0.008);
    metrics.set_upload_lag(0.25);
    metrics.observe_snapshot(4096, 0.02);
    metrics.observe_replay(0.5, 1234);
    metrics.set_imbalance_ratio(0.125);
    metrics.set_shard_state(shard_state::OWNED, 4090);
    metrics.set_shard_state(shard_state::RECOVERING, 6);
    metrics.set_desired_nodes(12);
    metrics.add_gc_reclaimed(1_048_576, 17);

    let text = metrics.render();

    for name in [
        "aggbalancer_ingest_events_total",
        "aggbalancer_ingest_batches_total",
        "aggbalancer_ack_latency_seconds",
        "aggbalancer_upload_lag_seconds",
        "aggbalancer_snapshot_bytes",
        "aggbalancer_snapshot_duration_seconds",
        "aggbalancer_replay_duration_seconds",
        "aggbalancer_replay_records",
        "aggbalancer_imbalance_ratio",
        "aggbalancer_shard_state",
        "aggbalancer_desired_nodes",
        "aggbalancer_gc_bytes_reclaimed_total",
        "aggbalancer_gc_objects_reclaimed_total",
    ] {
        assert!(text.contains(name), "missing {name}:\n{text}");
    }

    for label in [
        r#"result="accepted""#,
        r#"result="duplicate""#,
        r#"result="rejected""#,
        r#"ack="upload""#,
        r#"ack="fsync""#,
        r#"state="owned""#,
        r#"state="recovering""#,
    ] {
        assert!(text.contains(label), "missing label {label}:\n{text}");
    }

    assert!(
        text.contains(r#"aggbalancer_ingest_events_total{result="accepted"} 3"#),
        "{text}"
    );
    assert!(
        text.contains(r#"aggbalancer_ingest_batches_total{result="duplicate"} 1"#),
        "{text}"
    );
    assert!(
        text.contains(r#"aggbalancer_ack_latency_seconds_count{ack="fsync"} 2"#),
        "{text}"
    );
    assert!(
        text.contains(r#"aggbalancer_shard_state{state="owned"} 4090"#),
        "{text}"
    );
    assert!(
        text.contains("aggbalancer_gc_bytes_reclaimed_total 1048576"),
        "{text}"
    );
    assert!(
        text.contains("aggbalancer_gc_objects_reclaimed_total 17"),
        "{text}"
    );
}

#[test]
fn finite_label_sets_start_at_zero() {
    let text = Metrics::new().render();

    for label in [
        r#"aggbalancer_ingest_events_total{result="accepted"} 0"#,
        r#"aggbalancer_ingest_events_total{result="duplicate"} 0"#,
        r#"aggbalancer_ingest_events_total{result="rejected"} 0"#,
        r#"aggbalancer_ingest_batches_total{result="accepted"} 0"#,
        r#"aggbalancer_ack_latency_seconds_count{ack="upload"} 0"#,
        r#"aggbalancer_ack_latency_seconds_count{ack="fsync"} 0"#,
        r#"aggbalancer_shard_state{state="owned"} 0"#,
        r#"aggbalancer_shard_state{state="recovering"} 0"#,
        r#"aggbalancer_shard_state{state="released"} 0"#,
        r#"aggbalancer_shard_state{state="sealed"} 0"#,
    ] {
        assert!(text.contains(label), "missing zero series {label}:\n{text}");
    }
}

#[test]
fn counters_and_gauges_update_correctly() {
    let metrics = Metrics::new();

    metrics.record_ingest(IngestResult::Accepted, 2);
    metrics.record_ingest(IngestResult::Accepted, 5);
    metrics.record_batch(IngestResult::Rejected, 4);
    metrics.set_imbalance_ratio(0.15);
    metrics.set_shard_state("sealed", 3);
    metrics.set_desired_nodes(8);
    metrics.add_gc_reclaimed(100, 1);
    metrics.add_gc_reclaimed(50, 2);

    let text = metrics.render();

    assert!(
        text.contains(r#"aggbalancer_ingest_events_total{result="accepted"} 7"#),
        "{text}"
    );
    assert!(
        text.contains(r#"aggbalancer_ingest_batches_total{result="rejected"} 4"#),
        "{text}"
    );
    assert!(text.contains("aggbalancer_imbalance_ratio 0.15"), "{text}");
    assert!(
        text.contains(r#"aggbalancer_shard_state{state="sealed"} 3"#),
        "{text}"
    );
    assert!(text.contains("aggbalancer_desired_nodes 8"), "{text}");
    assert!(
        text.contains("aggbalancer_gc_bytes_reclaimed_total 150"),
        "{text}"
    );
    assert!(
        text.contains("aggbalancer_gc_objects_reclaimed_total 3"),
        "{text}"
    );

    // A clone is the same metric set, not a copy with separate values.
    let clone = metrics.clone();
    clone.record_ingest(IngestResult::Accepted, 1);
    assert!(
        metrics
            .render()
            .contains(r#"aggbalancer_ingest_events_total{result="accepted"} 8"#),
        "clone must share counters"
    );
}

#[tokio::test]
async fn metrics_endpoint_returns_text_exposition() {
    let metrics = Metrics::new();
    metrics.record_batch(IngestResult::Accepted, 1);
    metrics.set_desired_nodes(3);

    let response = aggbalancer_metrics::router(metrics)
        .oneshot(
            Request::builder()
                .uri("/metrics")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("service response");

    assert_eq!(response.status(), StatusCode::OK);
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .expect("content type")
        .to_str()
        .expect("utf-8 content type");
    assert_eq!(content_type, "text/plain; version=0.0.4; charset=utf-8");

    let body = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    let text = String::from_utf8(body.to_vec()).expect("utf-8 body");
    assert!(
        text.contains(r#"aggbalancer_ingest_batches_total{result="accepted"} 1"#),
        "{text}"
    );
    assert!(text.contains("aggbalancer_desired_nodes 3"), "{text}");
}
