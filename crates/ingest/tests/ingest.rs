//! Ingest tests use fakes for the two seams, so the only network test needs no
//! listener. One axum router test exercises the thin HTTP adapter end to end.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use aggbalancer_core::{
    AckMode, Incarnation, Member, MemberState, NodeId, RingDocument, Rule, RuleMatch, ShardId,
    StreamName, TenantId, shard_for,
};
use aggbalancer_ingest::{
    AppendAck, FORWARDED_HEADER, Forwarded, Forwarder, IngestConfig, IngestError, IngestEvent,
    IngestObservation, IngestObserver, IngestOutcome, Ingestor, ShardSink, StaticRing, router,
};
use async_trait::async_trait;
use axum::body::Body;
use axum::http::{HeaderMap, Method, Request, StatusCode, header::RETRY_AFTER};
use http_body_util::BodyExt;
use tokio::sync::Mutex;
use tower::ServiceExt;

// ---------------------------------------------------------------------------
// Fakes
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct SinkCall {
    tenant: TenantId,
    stream: StreamName,
    shard: ShardId,
    events: Vec<IngestEvent>,
    ack: AckMode,
}

#[derive(Default)]
struct FakeSink {
    calls: Mutex<Vec<SinkCall>>,
    delay: Option<Duration>,
}

impl FakeSink {
    fn with_delay(mut self, delay: Duration) -> Self {
        self.delay = Some(delay);
        self
    }

    async fn calls(&self) -> Vec<SinkCall> {
        self.calls.lock().await.clone()
    }
}

#[async_trait]
impl ShardSink for FakeSink {
    async fn append(
        &self,
        tenant: &TenantId,
        stream: &StreamName,
        shard: ShardId,
        events: &[IngestEvent],
        ack: AckMode,
    ) -> Result<AppendAck, IngestError> {
        if let Some(delay) = self.delay {
            tokio::time::sleep(delay).await;
        }
        self.calls.lock().await.push(SinkCall {
            tenant: tenant.clone(),
            stream: stream.clone(),
            shard,
            events: events.to_vec(),
            ack,
        });
        Ok(AppendAck::accepted(events.len()))
    }
}

/// Fails the first append with an object-store error, then succeeds.
#[derive(Default)]
struct FlakySink {
    attempts: AtomicUsize,
    calls: Mutex<Vec<SinkCall>>,
}

#[async_trait]
impl ShardSink for FlakySink {
    async fn append(
        &self,
        tenant: &TenantId,
        stream: &StreamName,
        shard: ShardId,
        events: &[IngestEvent],
        ack: AckMode,
    ) -> Result<AppendAck, IngestError> {
        if self.attempts.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(IngestError::object_store_unavailable(
                "injected object-store failure",
            ));
        }
        self.calls.lock().await.push(SinkCall {
            tenant: tenant.clone(),
            stream: stream.clone(),
            shard,
            events: events.to_vec(),
            ack,
        });
        Ok(AppendAck::accepted(events.len()))
    }
}

#[derive(Clone, Debug)]
struct ForwardCall {
    address: String,
    tenant: TenantId,
    stream: StreamName,
    body: Vec<u8>,
}

struct FakeForwarder {
    calls: Mutex<Vec<ForwardCall>>,
    response: Mutex<Forwarded>,
}

impl Default for FakeForwarder {
    fn default() -> Self {
        Self::new(Forwarded::new(202, 0, 0, Vec::new()))
    }
}

impl FakeForwarder {
    fn new(response: Forwarded) -> Self {
        Self {
            calls: Mutex::new(Vec::new()),
            response: Mutex::new(response),
        }
    }

    async fn calls(&self) -> Vec<ForwardCall> {
        self.calls.lock().await.clone()
    }
}

#[async_trait]
impl Forwarder for FakeForwarder {
    async fn forward(
        &self,
        address: &str,
        tenant: &TenantId,
        stream: &StreamName,
        body: &[u8],
    ) -> Result<Forwarded, IngestError> {
        self.calls.lock().await.push(ForwardCall {
            address: address.to_owned(),
            tenant: tenant.clone(),
            stream: stream.clone(),
            body: body.to_vec(),
        });
        Ok(self.response.lock().await.clone())
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn member(id: &str, address: &str) -> Member {
    Member {
        id: NodeId(id.to_owned()),
        address: address.to_owned(),
        weight: 1.0,
        state: MemberState::Active,
        incarnation: Incarnation(1),
    }
}

/// A ring with two active nodes and the shard of `(tenant, stream)` overridden
/// to `owner`.
fn ring_with_owner(
    tenant: &str,
    stream: &str,
    owner: &str,
    rules: Vec<Rule>,
) -> (StaticRing, ShardId) {
    let mut ring = RingDocument::new(64);
    ring.members = vec![
        member("n1", "127.0.0.1:9001"),
        member("n2", "127.0.0.1:9002"),
    ];
    ring.rules = rules;
    let shard = shard_for(
        &TenantId(tenant.to_owned()),
        &StreamName(stream.to_owned()),
        ring.shard_count,
    );
    ring.overrides.insert(shard, NodeId(owner.to_owned()));
    (StaticRing::new(ring), shard)
}

fn event_line(ts: i64, id: Option<&str>) -> String {
    match id {
        Some(id) => format!(r#"{{"ts":{ts},"id":"{id}","n":1}}"#),
        None => format!(r#"{{"ts":{ts},"n":1}}"#),
    }
}

fn ndjson(lines: &[String]) -> String {
    let mut body = lines.join("\n");
    body.push('\n');
    body
}

fn tenant(value: &str) -> TenantId {
    TenantId(value.to_owned())
}

fn stream(value: &str) -> StreamName {
    StreamName(value.to_owned())
}

async fn response_json(
    response: axum::response::Response,
) -> (StatusCode, HeaderMap, serde_json::Value) {
    let status = response.status();
    let headers = response.headers().clone();
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("response body")
        .to_bytes();
    let value = serde_json::from_slice(&bytes).unwrap_or(serde_json::Value::Null);
    (status, headers, value)
}

fn post(uri: &str, body: impl Into<Body>) -> Request<Body> {
    Request::builder()
        .method(Method::POST)
        .uri(uri)
        .body(body.into())
        .expect("request")
}

// ---------------------------------------------------------------------------
// Forwarding and local append
// ---------------------------------------------------------------------------

#[tokio::test]
async fn non_owner_forwards_raw_batch_once_and_relays_owner_result() {
    let (ring, _shard) = ring_with_owner("acme", "events", "n1", Vec::new());
    let sink = Arc::new(FakeSink::default());
    let owner_body = br#"{"accepted":3,"duplicate":1,"ack":"fsync"}"#.to_vec();
    let forwarder = Arc::new(FakeForwarder::new(Forwarded::new(
        202,
        3,
        1,
        owner_body.clone(),
    )));
    let ingestor = Ingestor::new("n2", ring, Arc::clone(&sink), Arc::clone(&forwarder));

    let body = ndjson(&[event_line(1, Some("a")), event_line(2, Some("b"))]);
    let outcome = ingestor
        .ingest(&tenant("acme"), &stream("events"), body.as_bytes(), false)
        .await
        .expect("forwarded ingest");

    assert!(outcome.is_forwarded());
    assert_eq!(outcome.accepted(), 3);
    assert_eq!(outcome.duplicate(), 1);
    match outcome {
        IngestOutcome::Forwarded(forwarded) => {
            assert_eq!(forwarded.status, 202);
            assert_eq!(forwarded.body, owner_body);
        }
        IngestOutcome::Local { .. } => panic!("expected a forwarded outcome"),
    }

    let calls = forwarder.calls().await;
    assert_eq!(calls.len(), 1, "the batch must be forwarded exactly once");
    assert_eq!(calls[0].address, "127.0.0.1:9001");
    assert_eq!(calls[0].tenant, tenant("acme"));
    assert_eq!(calls[0].stream, stream("events"));
    assert_eq!(calls[0].body, body.as_bytes());
    assert!(sink.calls().await.is_empty(), "non-owner must not append");
}

#[tokio::test]
async fn owner_appends_once_with_upload_ack_by_default() {
    let (ring, shard) = ring_with_owner("acme", "events", "n2", Vec::new());
    let sink = Arc::new(FakeSink::default());
    let forwarder = Arc::new(FakeForwarder::default());
    let ingestor = Ingestor::new("n2", ring, Arc::clone(&sink), Arc::clone(&forwarder));

    let body = ndjson(&[
        event_line(1_700_000_000_000, Some("a")),
        event_line(1_700_000_000_001, Some("b")),
    ]);
    let outcome = ingestor
        .ingest(&tenant("acme"), &stream("events"), body.as_bytes(), false)
        .await
        .expect("local ingest");

    assert_eq!(outcome.accepted(), 2);
    assert_eq!(outcome.duplicate(), 0);
    assert_eq!(outcome.ack_mode(), Some(AckMode::Upload));
    assert!(forwarder.calls().await.is_empty());

    let calls = sink.calls().await;
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].tenant, tenant("acme"));
    assert_eq!(calls[0].stream, stream("events"));
    assert_eq!(calls[0].shard, shard);
    assert_eq!(calls[0].ack, AckMode::Upload);
    assert_eq!(calls[0].events.len(), 2);
    assert_eq!(calls[0].events[0].time_ms, 1_700_000_000_000);
    assert_eq!(calls[0].events[0].event_id.as_deref(), Some("a"));
}

#[tokio::test]
async fn per_stream_ack_rule_selects_fsync() {
    let rule = Rule {
        matcher: RuleMatch {
            tenant: Some(tenant("acme")),
            stream: Some(stream("audit")),
            node: None,
        },
        ack: Some(AckMode::Fsync),
        ..Rule::default()
    };
    let (ring, shard) = ring_with_owner("acme", "audit", "n2", vec![rule]);
    let sink = Arc::new(FakeSink::default());
    let forwarder = Arc::new(FakeForwarder::default());
    let ingestor = Ingestor::new("n2", ring, Arc::clone(&sink), Arc::clone(&forwarder));

    let body = ndjson(&[event_line(10, Some("a"))]);
    let outcome = ingestor
        .ingest(&tenant("acme"), &stream("audit"), body.as_bytes(), false)
        .await
        .expect("local ingest");

    assert_eq!(outcome.ack_mode(), Some(AckMode::Fsync));
    let calls = sink.calls().await;
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].shard, shard);
    assert_eq!(calls[0].ack, AckMode::Fsync);
}

#[tokio::test]
async fn parses_numeric_and_rfc3339_timestamps_and_both_id_fields() {
    let (ring, _shard) = ring_with_owner("acme", "events", "n2", Vec::new());
    let sink = Arc::new(FakeSink::default());
    let ingestor = Ingestor::new(
        "n2",
        ring,
        Arc::clone(&sink),
        Arc::new(FakeForwarder::default()),
    );

    let rfc3339 = "2026-12-04T01:02:03Z";
    let expected =
        (time::OffsetDateTime::parse(rfc3339, &time::format_description::well_known::Rfc3339)
            .unwrap()
            .unix_timestamp_nanos()
            / 1_000_000) as i64;
    let body = format!(
        "{{\"ts\":{rfc3339:?},\"event_id\":\"rfc\"}}\n\
         {{\"ts\":12345,\"id\":\"num\"}}\n"
    );
    ingestor
        .ingest(&tenant("acme"), &stream("events"), body.as_bytes(), false)
        .await
        .expect("local ingest");

    let calls = sink.calls().await;
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].events[0].time_ms, expected);
    assert_eq!(calls[0].events[0].event_id.as_deref(), Some("rfc"));
    assert_eq!(calls[0].events[1].time_ms, 12_345);
    assert_eq!(calls[0].events[1].event_id.as_deref(), Some("num"));
}

// ---------------------------------------------------------------------------
// Deduplication
// ---------------------------------------------------------------------------

#[tokio::test]
async fn duplicate_ids_apply_once_and_missing_ids_remain_at_least_once() {
    let (ring, _shard) = ring_with_owner("acme", "events", "n2", Vec::new());
    let sink = Arc::new(FakeSink::default());
    let ingestor = Ingestor::new(
        "n2",
        ring,
        Arc::clone(&sink),
        Arc::new(FakeForwarder::default()),
    );

    let body = ndjson(&[
        event_line(1, Some("a")),
        event_line(2, Some("a")),
        event_line(3, None),
        event_line(4, Some("b")),
    ]);

    let first = ingestor
        .ingest(&tenant("acme"), &stream("events"), body.as_bytes(), false)
        .await
        .expect("first ingest");
    assert_eq!(first.accepted(), 3);
    assert_eq!(first.duplicate(), 1);

    let second = ingestor
        .ingest(&tenant("acme"), &stream("events"), body.as_bytes(), false)
        .await
        .expect("retry ingest");
    assert_eq!(second.accepted(), 1, "only the id-less event is new");
    assert_eq!(second.duplicate(), 3);

    let calls = sink.calls().await;
    assert_eq!(calls.len(), 2);
    assert_eq!(calls[0].events.len(), 3);
    assert_eq!(calls[1].events.len(), 1);
    assert_eq!(calls[1].events[0].event_id, None);
    assert_eq!(calls[1].events[0].time_ms, 3);

    let appended_ids: Vec<_> = calls
        .iter()
        .flat_map(|call| call.events.iter())
        .filter_map(|event| event.event_id.as_deref())
        .collect();
    assert_eq!(appended_ids, vec!["a", "b"]);
}

#[tokio::test]
async fn concurrent_duplicate_submissions_append_once() {
    let (ring, _shard) = ring_with_owner("acme", "events", "n2", Vec::new());
    let sink = Arc::new(FakeSink::default().with_delay(Duration::from_millis(50)));
    let ingestor = Ingestor::new(
        "n2",
        ring,
        Arc::clone(&sink),
        Arc::new(FakeForwarder::default()),
    );

    let body = ndjson(&[event_line(1, Some("same"))]);
    let tenant = tenant("acme");
    let stream = stream("events");
    let (left, right) = tokio::join!(
        ingestor.ingest(&tenant, &stream, body.as_bytes(), false),
        ingestor.ingest(&tenant, &stream, body.as_bytes(), false),
    );
    let left = left.expect("left ingest");
    let right = right.expect("right ingest");

    let mut accepted = [left.accepted(), right.accepted()];
    accepted.sort_unstable();
    assert_eq!(accepted, [0, 1]);

    let mut duplicates = [left.duplicate(), right.duplicate()];
    duplicates.sort_unstable();
    assert_eq!(duplicates, [0, 1]);

    let calls = sink.calls().await;
    assert_eq!(calls.len(), 1, "the racing duplicate must not append twice");
    assert_eq!(calls[0].events.len(), 1);
}

// ---------------------------------------------------------------------------
// Observer seam
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq)]
enum Recorded {
    Accepted {
        accepted: u64,
        duplicate: u64,
        ack_mode: AckMode,
    },
    Duplicate {
        duplicate: u64,
        ack_mode: AckMode,
    },
    Forwarded {
        status: u16,
        accepted: u64,
        duplicate: u64,
    },
    Rejected {
        status: u16,
        message: String,
    },
}

#[derive(Default)]
struct RecordingObserver {
    observations: std::sync::Mutex<Vec<(Recorded, Duration)>>,
}

impl RecordingObserver {
    fn observations(&self) -> Vec<(Recorded, Duration)> {
        self.observations.lock().expect("observer lock").clone()
    }
}

impl IngestObserver for RecordingObserver {
    fn observe(&self, observation: IngestObservation<'_>, elapsed: Duration) {
        let recorded = match observation {
            IngestObservation::Accepted {
                accepted,
                duplicate,
                ack_mode,
            } => Recorded::Accepted {
                accepted,
                duplicate,
                ack_mode,
            },
            IngestObservation::Duplicate {
                duplicate,
                ack_mode,
            } => Recorded::Duplicate {
                duplicate,
                ack_mode,
            },
            IngestObservation::Forwarded {
                status,
                accepted,
                duplicate,
            } => Recorded::Forwarded {
                status,
                accepted,
                duplicate,
            },
            IngestObservation::Rejected(error) => Recorded::Rejected {
                status: error.status_code(),
                message: error.to_string(),
            },
        };
        self.observations
            .lock()
            .expect("observer lock")
            .push((recorded, elapsed));
    }
}

#[tokio::test]
async fn observer_reports_local_accepted_with_ack_mode_and_elapsed() {
    let (ring, _shard) = ring_with_owner("acme", "events", "n2", Vec::new());
    let observer = Arc::new(RecordingObserver::default());
    let ingestor = Ingestor::new(
        "n2",
        ring,
        Arc::new(FakeSink::default()),
        Arc::new(FakeForwarder::default()),
    )
    .with_observer(observer.clone());

    let body = ndjson(&[event_line(1, Some("a")), event_line(2, Some("b"))]);
    ingestor
        .ingest(&tenant("acme"), &stream("events"), body.as_bytes(), false)
        .await
        .expect("local ingest");

    let observations = observer.observations();
    assert_eq!(
        observations.len(),
        1,
        "observer must be called exactly once"
    );
    assert_eq!(
        observations[0].0,
        Recorded::Accepted {
            accepted: 2,
            duplicate: 0,
            ack_mode: AckMode::Upload,
        }
    );
    assert!(
        observations[0].1 >= Duration::ZERO,
        "elapsed duration must be non-negative"
    );
}

#[tokio::test]
async fn observer_reports_duplicate_with_preserved_fsync_ack_mode() {
    let rule = Rule {
        matcher: RuleMatch {
            tenant: Some(tenant("acme")),
            stream: Some(stream("audit")),
            node: None,
        },
        ack: Some(AckMode::Fsync),
        ..Rule::default()
    };
    let (ring, _shard) = ring_with_owner("acme", "audit", "n2", vec![rule]);
    let observer = Arc::new(RecordingObserver::default());
    let ingestor = Ingestor::new(
        "n2",
        ring,
        Arc::new(FakeSink::default()),
        Arc::new(FakeForwarder::default()),
    )
    .with_observer(observer.clone());

    let body = ndjson(&[event_line(1, Some("same"))]);
    ingestor
        .ingest(&tenant("acme"), &stream("audit"), body.as_bytes(), false)
        .await
        .expect("first ingest");
    ingestor
        .ingest(&tenant("acme"), &stream("audit"), body.as_bytes(), false)
        .await
        .expect("duplicate ingest");

    let observations = observer.observations();
    assert_eq!(observations.len(), 2, "one observation per request");
    assert_eq!(
        observations[0].0,
        Recorded::Accepted {
            accepted: 1,
            duplicate: 0,
            ack_mode: AckMode::Fsync,
        }
    );
    assert_eq!(
        observations[1].0,
        Recorded::Duplicate {
            duplicate: 1,
            ack_mode: AckMode::Fsync,
        }
    );
    assert!(
        observations
            .iter()
            .all(|(_, elapsed)| *elapsed >= Duration::ZERO)
    );
}

#[tokio::test]
async fn observer_reports_forwarded_owner_result() {
    let (ring, _shard) = ring_with_owner("acme", "events", "n1", Vec::new());
    let forwarder = Arc::new(FakeForwarder::new(Forwarded::new(202, 3, 1, Vec::new())));
    let observer = Arc::new(RecordingObserver::default());
    let ingestor = Ingestor::new("n2", ring, Arc::new(FakeSink::default()), forwarder)
        .with_observer(observer.clone());

    let body = ndjson(&[event_line(1, Some("a"))]);
    ingestor
        .ingest(&tenant("acme"), &stream("events"), body.as_bytes(), false)
        .await
        .expect("forwarded ingest");

    let observations = observer.observations();
    assert_eq!(observations.len(), 1);
    assert_eq!(
        observations[0].0,
        Recorded::Forwarded {
            status: 202,
            accepted: 3,
            duplicate: 1,
        }
    );
}

#[tokio::test]
async fn observer_reports_parse_and_backpressure_errors_once() {
    let (ring, _shard) = ring_with_owner("acme", "events", "n2", Vec::new());
    let observer = Arc::new(RecordingObserver::default());
    let parse_ingestor = Ingestor::new(
        "n2",
        ring.clone(),
        Arc::new(FakeSink::default()),
        Arc::new(FakeForwarder::default()),
    )
    .with_observer(observer.clone());

    let error = parse_ingestor
        .ingest(&tenant("acme"), &stream("events"), b"not json\n", false)
        .await
        .expect_err("malformed input must fail");
    assert_eq!(error.status_code(), 400);

    let backpressure_ingestor = Ingestor::new(
        "n2",
        ring,
        Arc::new(FakeSink::default()),
        Arc::new(FakeForwarder::default()),
    )
    .with_config(
        IngestConfig::default()
            .with_max_in_flight_bytes(4)
            .with_retry_after_secs(3),
    )
    .with_observer(observer.clone());
    let error = backpressure_ingestor
        .ingest(&tenant("acme"), &stream("events"), b"{\"ts\":1}\n", false)
        .await
        .expect_err("backpressure must fail");
    assert_eq!(error.status_code(), 503);

    let observations = observer.observations();
    assert_eq!(observations.len(), 2, "one observation per request");
    assert!(matches!(
        observations[0].0,
        Recorded::Rejected { status: 400, .. }
    ));
    assert!(matches!(
        observations[1].0,
        Recorded::Rejected { status: 503, .. }
    ));
    assert!(
        observations
            .iter()
            .all(|(_, elapsed)| *elapsed >= Duration::ZERO)
    );
}

// ---------------------------------------------------------------------------
// Malformed input and limits
// ---------------------------------------------------------------------------

#[tokio::test]
async fn failed_append_is_not_remembered_and_can_be_retried() {
    let (ring, _shard) = ring_with_owner("acme", "events", "n2", Vec::new());
    let sink = Arc::new(FlakySink::default());
    let ingestor = Ingestor::new(
        "n2",
        ring,
        Arc::clone(&sink),
        Arc::new(FakeForwarder::default()),
    );

    let body = ndjson(&[event_line(1, Some("retry-me"))]);
    let error = ingestor
        .ingest(&tenant("acme"), &stream("events"), body.as_bytes(), false)
        .await
        .expect_err("first append fails");
    assert_eq!(error.status_code(), 503);
    assert!(sink.calls.lock().await.is_empty());

    let outcome = ingestor
        .ingest(&tenant("acme"), &stream("events"), body.as_bytes(), false)
        .await
        .expect("retry succeeds");
    assert_eq!(outcome.accepted(), 1);
    assert_eq!(outcome.duplicate(), 0);
    assert_eq!(sink.calls.lock().await.len(), 1);
}

#[tokio::test]
async fn malformed_line_reports_line_and_byte_offset_and_appends_nothing() {
    let (ring, _shard) = ring_with_owner("acme", "events", "n2", Vec::new());
    let sink = Arc::new(FakeSink::default());
    let forwarder = Arc::new(FakeForwarder::default());
    let ingestor = Ingestor::new("n2", ring, Arc::clone(&sink), Arc::clone(&forwarder));

    let body = "{\"ts\":1,\"id\":\"a\"}\n{\"ts\":2,\"id\":\"b\"}\nnot json\n";
    let expected_offset = body.find("not json").expect("marker");

    let error = ingestor
        .ingest(&tenant("acme"), &stream("events"), body.as_bytes(), false)
        .await
        .expect_err("malformed JSON must fail");

    match &error {
        IngestError::MalformedEvent {
            line, byte_offset, ..
        } => {
            assert_eq!(*line, 3);
            assert_eq!(*byte_offset, expected_offset);
        }
        other => panic!("unexpected error: {other}"),
    }
    assert_eq!(error.status_code(), 400);
    assert!(sink.calls().await.is_empty());
    assert!(forwarder.calls().await.is_empty());
}

#[tokio::test]
async fn oversized_batch_is_rejected_before_the_sink() {
    let (ring, _shard) = ring_with_owner("acme", "events", "n2", Vec::new());
    let sink = Arc::new(FakeSink::default());
    let ingestor = Ingestor::new(
        "n2",
        ring,
        Arc::clone(&sink),
        Arc::new(FakeForwarder::default()),
    )
    .with_config(IngestConfig::default().with_max_batch_bytes(10));

    let body = b"{\"ts\":123456789}";
    assert!(body.len() > 10);
    let error = ingestor
        .ingest(&tenant("acme"), &stream("events"), body, false)
        .await
        .expect_err("oversized body must fail");

    assert!(matches!(error, IngestError::BatchTooLarge { .. }));
    assert_eq!(error.status_code(), 413);
    assert!(sink.calls().await.is_empty());
}

#[tokio::test]
async fn empty_and_blank_batches_are_noops() {
    let (ring, _shard) = ring_with_owner("acme", "events", "n2", Vec::new());
    let sink = Arc::new(FakeSink::default());
    let ingestor = Ingestor::new(
        "n2",
        ring,
        Arc::clone(&sink),
        Arc::new(FakeForwarder::default()),
    );

    for body in [&b""[..], b"\n   \n\t\n"] {
        let outcome = ingestor
            .ingest(&tenant("acme"), &stream("events"), body, false)
            .await
            .expect("empty batch is a no-op");
        assert_eq!(outcome.accepted(), 0);
        assert_eq!(outcome.duplicate(), 0);
    }
    assert!(sink.calls().await.is_empty());
}

#[tokio::test]
async fn too_many_lines_is_rejected_before_the_sink() {
    let (ring, _shard) = ring_with_owner("acme", "events", "n2", Vec::new());
    let sink = Arc::new(FakeSink::default());
    let ingestor = Ingestor::new(
        "n2",
        ring,
        Arc::clone(&sink),
        Arc::new(FakeForwarder::default()),
    )
    .with_config(IngestConfig::default().with_max_lines(1));

    let body = ndjson(&[event_line(1, None), event_line(2, None)]);
    let error = ingestor
        .ingest(&tenant("acme"), &stream("events"), body.as_bytes(), false)
        .await
        .expect_err("too many lines must fail");

    assert!(matches!(error, IngestError::TooManyLines { .. }));
    assert_eq!(error.status_code(), 413);
    assert!(sink.calls().await.is_empty());
}

// ---------------------------------------------------------------------------
// HTTP adapter
// ---------------------------------------------------------------------------

#[tokio::test]
async fn router_accepts_an_owner_batch_end_to_end() {
    let (ring, _shard) = ring_with_owner("acme", "events", "n2", Vec::new());
    let sink = Arc::new(FakeSink::default());
    let ingestor = Arc::new(Ingestor::new(
        "n2",
        ring,
        Arc::clone(&sink),
        Arc::new(FakeForwarder::default()),
    ));

    let body = ndjson(&[
        event_line(1, Some("a")),
        event_line(2, Some("a")),
        event_line(3, None),
    ]);
    let response = router(ingestor)
        .oneshot(post("/ingest/acme/events", body))
        .await
        .expect("router response");

    let (status, _headers, json) = response_json(response).await;
    assert_eq!(status, StatusCode::ACCEPTED);
    assert_eq!(json["accepted"], 2);
    assert_eq!(json["duplicate"], 1);
    assert_eq!(json["ack"], "upload");
    assert_eq!(sink.calls().await.len(), 1);
}

#[tokio::test]
async fn router_backpressure_returns_503_with_retry_after_and_skips_sink() {
    let (ring, _shard) = ring_with_owner("acme", "events", "n2", Vec::new());
    let sink = Arc::new(FakeSink::default());
    let ingestor = Arc::new(
        Ingestor::new(
            "n2",
            ring,
            Arc::clone(&sink),
            Arc::new(FakeForwarder::default()),
        )
        .with_config(
            IngestConfig::default()
                .with_max_in_flight_bytes(1)
                .with_retry_after_secs(7),
        ),
    );

    let response = router(ingestor)
        .oneshot(post("/ingest/acme/events", r#"{"ts":1}"#))
        .await
        .expect("router response");

    let (status, headers, json) = response_json(response).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        headers.get(RETRY_AFTER).and_then(|v| v.to_str().ok()),
        Some("7")
    );
    assert!(json["error"].is_string());
    assert!(sink.calls().await.is_empty());
}

#[tokio::test]
async fn forwarded_marker_prevents_a_forwarding_loop() {
    let (ring, _shard) = ring_with_owner("acme", "events", "n1", Vec::new());
    let sink = Arc::new(FakeSink::default());
    let forwarder = Arc::new(FakeForwarder::default());
    let ingestor = Arc::new(Ingestor::new(
        "n2",
        ring,
        Arc::clone(&sink),
        Arc::clone(&forwarder),
    ));

    let body = ndjson(&[event_line(1, Some("a"))]);
    let response = router(ingestor)
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/ingest/acme/events")
                .header(FORWARDED_HEADER, "1")
                .body(Body::from(body))
                .expect("request"),
        )
        .await
        .expect("router response");

    let (status, headers, json) = response_json(response).await;
    assert_eq!(status, StatusCode::MISDIRECTED_REQUEST);
    assert!(headers.contains_key(RETRY_AFTER));
    assert!(json["error"].is_string());
    assert!(
        forwarder.calls().await.is_empty(),
        "a marked request must not be forwarded again"
    );
    assert!(sink.calls().await.is_empty());
}

#[tokio::test]
async fn router_relays_owner_forward_response() {
    let (ring, _shard) = ring_with_owner("acme", "events", "n1", Vec::new());
    let owner_body = br#"{"accepted":1,"duplicate":0}"#.to_vec();
    let forwarder = Arc::new(FakeForwarder::new(Forwarded::new(
        200,
        1,
        0,
        owner_body.clone(),
    )));
    let ingestor = Arc::new(Ingestor::new(
        "n2",
        ring,
        Arc::new(FakeSink::default()),
        Arc::clone(&forwarder),
    ));

    let response = router(ingestor)
        .oneshot(post(
            "/ingest/acme/events",
            ndjson(&[event_line(1, Some("a"))]),
        ))
        .await
        .expect("router response");

    let (status, _headers, json) = response_json(response).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json["accepted"], 1);
    assert_eq!(json["duplicate"], 0);
    assert_eq!(forwarder.calls().await.len(), 1);
}
