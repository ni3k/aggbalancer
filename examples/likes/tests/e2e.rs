//! End-to-end scenarios for the like/unlike example.
//!
//! Every test uses the real `LocalStore`, the real WAL/upload path and the real
//! plan engine. Event time is explicit, so replaying the tests does not depend
//! on the host clock. The service's query clock is a `FakeClock` fixed at `T`.

use std::path::Path;
use std::sync::Arc;

use aggbalancer_core::{Clock, FakeClock, Incarnation};
use aggbalancer_example_likes::{
    Action, BreakdownRow, LikeCounts, LikeEvent, LikesConfig, LikesService, RecordOutcome,
};
use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use tempfile::TempDir;
use tower::ServiceExt;

/// An epoch-aligned event-time base: 2023-11-14T22:15:00Z, exactly on a
/// five-minute boundary.
const T: i64 = 1_700_000_100_000;
const MINUTE: i64 = 60_000;
const WINDOW: i64 = 5 * MINUTE;

struct Fixture {
    _dir: TempDir,
    clock: Arc<FakeClock>,
    service: Arc<LikesService>,
}

async fn open_service(
    data_dir: &Path,
    wal_dir: &Path,
    clock: Arc<FakeClock>,
    incarnation: u64,
) -> LikesService {
    let config = LikesConfig::new(data_dir, wal_dir)
        .with_incarnation(Incarnation(incarnation))
        .with_shard_count(8);
    LikesService::open_with_clock(config, clock)
        .await
        .expect("open likes service")
}

async fn fixture() -> Fixture {
    let dir = tempfile::tempdir().expect("tempdir");
    let clock = Arc::new(FakeClock::new(T as u64));
    let service = open_service(
        &dir.path().join("store"),
        &dir.path().join("wal"),
        Arc::clone(&clock),
        1,
    )
    .await;
    Fixture {
        _dir: dir,
        clock,
        service: Arc::new(service),
    }
}

async fn put(
    service: &LikesService,
    id: &str,
    user: &str,
    post: &str,
    action: Action,
    ts: i64,
) -> RecordOutcome {
    service
        .record(LikeEvent::new(user, post, action, ts).with_id(id))
        .await
        .expect("record event")
}

fn counts(likes: i64, unlikes: i64) -> LikeCounts {
    LikeCounts {
        likes,
        unlikes,
        net_likes: likes - unlikes,
    }
}

#[tokio::test]
async fn alice_three_likes_and_one_unlike_net_two_all_time() {
    let fixture = fixture().await;
    put(
        &fixture.service,
        "a1",
        "alice",
        "p1",
        Action::Like,
        T - 4 * MINUTE,
    )
    .await;
    put(
        &fixture.service,
        "a2",
        "alice",
        "p1",
        Action::Like,
        T - 3 * MINUTE,
    )
    .await;
    put(
        &fixture.service,
        "a3",
        "alice",
        "p2",
        Action::Like,
        T - 2 * MINUTE,
    )
    .await;
    put(
        &fixture.service,
        "a4",
        "alice",
        "p1",
        Action::Unlike,
        T - MINUTE,
    )
    .await;

    assert_eq!(
        fixture
            .service
            .all_time_counts_for_user("alice")
            .await
            .expect("counts"),
        counts(3, 1)
    );
    assert_eq!(
        fixture
            .service
            .all_time_net_likes_for_user("alice")
            .await
            .expect("net"),
        2
    );
}

#[tokio::test]
async fn last_twenty_five_minutes_excludes_the_older_event() {
    let fixture = fixture().await;
    put(
        &fixture.service,
        "old",
        "alice",
        "p1",
        Action::Like,
        T - 40 * MINUTE,
    )
    .await;
    put(
        &fixture.service,
        "mid",
        "alice",
        "p1",
        Action::Like,
        T - 20 * MINUTE,
    )
    .await;
    put(
        &fixture.service,
        "new",
        "alice",
        "p1",
        Action::Like,
        T - 5 * MINUTE,
    )
    .await;

    assert_eq!(
        fixture
            .service
            .all_time_net_likes_for_user("alice")
            .await
            .expect("all time"),
        3
    );
    assert_eq!(
        fixture
            .service
            .counts_for_user("alice", T - 25 * MINUTE, T)
            .await
            .expect("last 25"),
        counts(2, 0)
    );
}

#[tokio::test]
async fn users_and_posts_are_isolated() {
    let fixture = fixture().await;
    put(
        &fixture.service,
        "a1",
        "alice",
        "p1",
        Action::Like,
        T - 30 * MINUTE,
    )
    .await;
    put(
        &fixture.service,
        "a2",
        "alice",
        "p2",
        Action::Like,
        T - 20 * MINUTE,
    )
    .await;
    put(
        &fixture.service,
        "b1",
        "bob",
        "p1",
        Action::Like,
        T - 15 * MINUTE,
    )
    .await;
    put(
        &fixture.service,
        "b2",
        "bob",
        "p2",
        Action::Unlike,
        T - 10 * MINUTE,
    )
    .await;
    put(
        &fixture.service,
        "c1",
        "carol",
        "p1",
        Action::Unlike,
        T - 5 * MINUTE,
    )
    .await;

    assert_eq!(
        fixture
            .service
            .all_time_counts_for_user("alice")
            .await
            .expect("alice"),
        counts(2, 0)
    );
    assert_eq!(
        fixture
            .service
            .all_time_counts_for_user("bob")
            .await
            .expect("bob"),
        counts(1, 1)
    );
    assert_eq!(
        fixture
            .service
            .all_time_counts_for_user("carol")
            .await
            .expect("carol"),
        counts(0, 1)
    );
    assert_eq!(
        fixture
            .service
            .all_time_counts_for_post("p1")
            .await
            .expect("p1"),
        counts(2, 1)
    );
    assert_eq!(
        fixture
            .service
            .all_time_counts_for_post("p2")
            .await
            .expect("p2"),
        counts(1, 1)
    );
}

#[tokio::test]
async fn duplicate_event_id_is_counted_once() {
    let fixture = fixture().await;
    let request = || LikeEvent::new("alice", "p1", Action::Like, T - MINUTE).with_id("same-id");

    assert_eq!(
        fixture.service.record(request()).await.expect("first"),
        RecordOutcome::Accepted
    );
    assert_eq!(
        fixture.service.record(request()).await.expect("second"),
        RecordOutcome::Duplicate
    );
    assert_eq!(
        fixture
            .service
            .all_time_counts_for_user("alice")
            .await
            .expect("counts"),
        counts(1, 0)
    );
}

#[tokio::test]
async fn unlike_before_like_is_negative_until_matched() {
    let fixture = fixture().await;
    put(
        &fixture.service,
        "unlike-first",
        "alice",
        "p1",
        Action::Unlike,
        T - 2 * MINUTE,
    )
    .await;
    assert_eq!(
        fixture
            .service
            .all_time_net_likes_for_user("alice")
            .await
            .expect("after unlike"),
        -1,
        "an unlike with no preceding like is stored as a negative net contribution"
    );

    put(
        &fixture.service,
        "like-second",
        "alice",
        "p1",
        Action::Like,
        T - MINUTE,
    )
    .await;
    assert_eq!(
        fixture
            .service
            .all_time_counts_for_user("alice")
            .await
            .expect("after like"),
        counts(1, 1)
    );
    assert_eq!(
        fixture
            .service
            .all_time_net_likes_for_user("alice")
            .await
            .expect("net"),
        0
    );
}

#[tokio::test]
async fn events_on_both_sides_of_a_window_boundary_sum_over_the_range() {
    let fixture = fixture().await;
    let before = T - 5 * MINUTE - 1; // window [T-10m, T-5m)
    let after = T - 5 * MINUTE + 1; // window [T-5m, T)
    put(
        &fixture.service,
        "before",
        "alice",
        "p1",
        Action::Like,
        before,
    )
    .await;
    put(
        &fixture.service,
        "after",
        "alice",
        "p1",
        Action::Like,
        after,
    )
    .await;

    assert_eq!(
        fixture
            .service
            .counts_for_user("alice", T - 15 * MINUTE, T)
            .await
            .expect("both windows"),
        counts(2, 0)
    );
    assert_eq!(
        fixture
            .service
            .counts_for_user("alice", T - 5 * MINUTE, T)
            .await
            .expect("second window only"),
        counts(1, 0)
    );
}

#[tokio::test]
async fn http_post_then_get_under_twenty_five_minutes() {
    let fixture = fixture().await;
    let app = fixture.service.router();

    for (id, action, ts) in [
        ("h1", "like", T - 10 * MINUTE),
        ("h2", "like", T - 5 * MINUTE),
        ("h3", "unlike", T - MINUTE),
    ] {
        let body = json!({
            "id": id,
            "user_id": "alice",
            "post_id": "p1",
            "action": action,
            "ts": ts,
        });
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/likes")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .expect("request"),
            )
            .await
            .expect("post");
        assert_eq!(response.status(), StatusCode::ACCEPTED);
    }

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!("/users/alice/likes?minutes=25&now={T}"))
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("get");
    assert_eq!(response.status(), StatusCode::OK);
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    let body: Value = serde_json::from_slice(&bytes).expect("json body");
    assert_eq!(body["user_id"], "alice");
    assert_eq!(body["from_ms"], T - 25 * MINUTE);
    assert_eq!(body["to_ms"], T);
    assert_eq!(body["likes"], 2);
    assert_eq!(body["unlikes"], 1);
    assert_eq!(body["net_likes"], 1);
    assert_eq!(body["by_post"][0]["post_id"], "p1");
    assert_eq!(body["by_post"][0]["net_likes"], 1);

    let response = app
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("health");
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn malformed_http_input_returns_json_400() {
    let fixture = fixture().await;
    let app = fixture.service.router();

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/likes")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({
                        "user_id": "alice",
                        "post_id": "p1",
                        "action": "love",
                        "ts": T,
                    })
                    .to_string(),
                ))
                .expect("request"),
        )
        .await
        .expect("bad action");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    let body: Value = serde_json::from_slice(&bytes).expect("json error");
    assert!(
        body["error"]
            .as_str()
            .is_some_and(|text| text.contains("action"))
    );

    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/likes")
                .header("content-type", "application/json")
                .body(Body::from("{"))
                .expect("request"),
        )
        .await
        .expect("bad json");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let response = app
        .oneshot(
            Request::builder()
                .uri("/users/alice/likes?minutes=not-a-number")
                .body(Body::empty())
                .expect("request"),
        )
        .await
        .expect("bad query");
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn local_store_restart_keeps_acknowledged_likes_queryable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let data = dir.path().join("store");
    let wal = dir.path().join("wal");
    let clock = Arc::new(FakeClock::new(T as u64));

    {
        let service = open_service(&data, &wal, Arc::clone(&clock), 1).await;
        put(&service, "r1", "alice", "p1", Action::Like, T - 10 * MINUTE).await;
        put(&service, "r2", "alice", "p1", Action::Like, T - 5 * MINUTE).await;
        put(&service, "r3", "alice", "p2", Action::Like, T - 2 * MINUTE).await;
        put(&service, "r4", "alice", "p1", Action::Unlike, T - MINUTE).await;
        assert_eq!(
            service
                .all_time_counts_for_user("alice")
                .await
                .expect("before restart"),
            counts(3, 1)
        );
    }

    // A new incarnation recovers the previous writer's uploaded WAL through the
    // normal snapshot + replay path.
    let reopened = open_service(&data, &wal, Arc::clone(&clock), 2).await;
    assert_eq!(
        reopened
            .all_time_counts_for_user("alice")
            .await
            .expect("after restart"),
        counts(3, 1)
    );
    assert_eq!(
        reopened
            .all_time_net_likes_for_user("alice")
            .await
            .expect("after restart net"),
        2
    );
}

#[tokio::test]
async fn mixed_workload_matches_expected_breakdown_table() {
    let fixture = fixture().await;
    // Deliberately chronological: the engine uses event time, so out-of-order
    // input beyond the (zero) allowed lateness is dropped as late.
    let events = [
        ("a1", "alice", "p1", Action::Like, T - 40 * MINUTE),
        ("b1", "bob", "p1", Action::Like, T - 30 * MINUTE),
        ("a2", "alice", "p1", Action::Like, T - 20 * MINUTE),
        ("b2", "bob", "p2", Action::Unlike, T - 15 * MINUTE),
        ("a3", "alice", "p1", Action::Unlike, T - 10 * MINUTE),
        ("a4", "alice", "p2", Action::Like, T - 5 * MINUTE),
        ("b3", "bob", "p2", Action::Like, T - 3 * MINUTE),
        ("c1", "carol", "p2", Action::Like, T - MINUTE),
    ];
    for (id, user, post, action, ts) in events {
        put(&fixture.service, id, user, post, action, ts).await;
    }

    let expected = vec![
        BreakdownRow {
            user_id: "alice".to_owned(),
            post_id: "p1".to_owned(),
            likes: 2,
            unlikes: 1,
            net_likes: 1,
        },
        BreakdownRow {
            user_id: "alice".to_owned(),
            post_id: "p2".to_owned(),
            likes: 1,
            unlikes: 0,
            net_likes: 1,
        },
        BreakdownRow {
            user_id: "bob".to_owned(),
            post_id: "p1".to_owned(),
            likes: 1,
            unlikes: 0,
            net_likes: 1,
        },
        BreakdownRow {
            user_id: "bob".to_owned(),
            post_id: "p2".to_owned(),
            likes: 1,
            unlikes: 1,
            net_likes: 0,
        },
        BreakdownRow {
            user_id: "carol".to_owned(),
            post_id: "p2".to_owned(),
            likes: 1,
            unlikes: 0,
            net_likes: 1,
        },
    ];
    assert_eq!(
        fixture
            .service
            .all_time_breakdown()
            .await
            .expect("breakdown"),
        expected
    );

    assert_eq!(
        fixture
            .service
            .all_time_counts_for_user("alice")
            .await
            .expect("alice all time"),
        counts(3, 1)
    );
    assert_eq!(
        fixture
            .service
            .all_time_counts_for_user("bob")
            .await
            .expect("bob all time"),
        counts(2, 1)
    );
    assert_eq!(
        fixture
            .service
            .all_time_counts_for_post("p1")
            .await
            .expect("p1 all time"),
        counts(3, 1)
    );
    assert_eq!(
        fixture
            .service
            .all_time_counts_for_post("p2")
            .await
            .expect("p2 all time"),
        counts(3, 1)
    );
    assert_eq!(
        fixture
            .service
            .counts_for_user("alice", T - 25 * MINUTE, T)
            .await
            .expect("alice last 25"),
        counts(2, 1)
    );

    let alice = fixture
        .service
        .all_time_user_summary("alice", None)
        .await
        .expect("alice summary");
    assert_eq!(alice.by_post.len(), 2);
    assert_eq!(alice.by_post[0].post_id, "p1");
    assert_eq!(alice.by_post[0].net_likes, 1);
    assert_eq!(alice.by_post[1].post_id, "p2");
    assert_eq!(alice.by_post[1].net_likes, 1);
}

#[tokio::test]
async fn window_alignment_includes_partial_windows() {
    let fixture = fixture().await;
    // One event before `from` but inside the same five-minute window. Range
    // aggregates cannot split a window, so this is included by design.
    let from = T - 7 * MINUTE;
    put(
        &fixture.service,
        "before-from",
        "alice",
        "p1",
        Action::Like,
        T - 9 * MINUTE,
    )
    .await;
    put(
        &fixture.service,
        "inside",
        "alice",
        "p1",
        Action::Like,
        T - 6 * MINUTE,
    )
    .await;

    assert_eq!(
        fixture
            .service
            .counts_for_user("alice", from, T)
            .await
            .expect("counts"),
        counts(2, 0)
    );
    assert_eq!(WINDOW, 5 * MINUTE);
    assert!(fixture.clock.wall_millis() == T as u64);
}
