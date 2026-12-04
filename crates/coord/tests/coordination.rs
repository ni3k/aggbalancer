//! Integration tests for the coordination primitives.
//!
//! These use the in-memory object store and the core fake clock so that stale
//! detection and compare-and-swap races are deterministic.

use std::sync::Arc;
use std::sync::Barrier;

use aggbalancer_coord::{
    CONTROLLER_KEY, ControllerLeaseStore, CoordError, Lease, LeaseStore, Liveness,
    RING_HISTORY_PREFIX, RING_KEY, RingStore, RingWatcher, STALE_AFTER_MS, StalenessTracker,
    history_key, lease_key,
};
use aggbalancer_core::{
    Clock, Epoch, FakeClock, Incarnation, Member, MemberState, NodeId, ObjectStore, RingDocument,
};
use aggbalancer_objstore::MemoryStore;

fn test_lease(node: &str, incarnation: u64, counter: u64) -> Lease {
    Lease {
        node: NodeId::from(node),
        address: format!("10.0.0.1:{node}"),
        incarnation: Incarnation(incarnation),
        counter,
        written_at_ms: 0,
    }
}

fn member(name: &str) -> Member {
    Member {
        id: NodeId::from(name),
        address: format!("10.0.0.9:{name}"),
        weight: 1.0,
        state: MemberState::Active,
        incarnation: Incarnation(1),
    }
}

fn history_versions(metas: &[aggbalancer_core::ObjectMeta]) -> Vec<u64> {
    let mut versions: Vec<u64> = metas
        .iter()
        .filter_map(|meta| meta.key.strip_prefix(RING_HISTORY_PREFIX))
        .filter_map(|version| version.parse().ok())
        .collect();
    versions.sort_unstable();
    versions
}

#[tokio::test]
async fn lease_heartbeat_creates_increments_and_fences_other_incarnations() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_700_000_000_000));
    let leases = LeaseStore::new(store.clone(), clock.clone());
    let node = NodeId::from("n1");

    let first = leases
        .create(&node, "10.0.0.13:8080", Incarnation(1))
        .await
        .unwrap();
    assert_eq!(first.counter, 1);
    assert_eq!(first.incarnation, Incarnation(1));
    assert_eq!(first.written_at_ms, 1_700_000_000_000);

    clock.advance(3_000);
    let second = leases
        .renew(&node, "10.0.0.13:8080", Incarnation(1))
        .await
        .unwrap();
    assert_eq!(second.counter, 2);
    assert_eq!(second.written_at_ms, 1_700_000_003_000);
    assert_eq!(leases.read(&node).await.unwrap().unwrap(), second);

    let third = leases
        .renew(&node, "10.0.0.13:8080", Incarnation(1))
        .await
        .unwrap();
    assert_eq!(third.counter, 3);

    let error = leases
        .renew(&node, "10.0.0.13:8080", Incarnation(2))
        .await
        .unwrap_err();
    match error {
        CoordError::Fenced(fenced) => {
            assert_eq!(fenced.stored_node, node);
            assert_eq!(fenced.stored_incarnation, Incarnation(1));
            assert_eq!(fenced.attempted_incarnation, Incarnation(2));
        }
        other => panic!("expected Fenced, got {other:?}"),
    }
    // The fenced renewal wrote nothing.
    assert_eq!(leases.read(&node).await.unwrap().unwrap().counter, 3);
}

#[tokio::test]
async fn lease_create_is_put_if_absent() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_000));
    let leases = LeaseStore::new(store.clone(), clock);
    let node = NodeId::from("n1");

    leases.create(&node, "addr", Incarnation(1)).await.unwrap();
    let error = leases
        .create(&node, "addr", Incarnation(1))
        .await
        .unwrap_err();
    assert!(matches!(error, CoordError::LeaseExists(n) if n == node));
}

#[tokio::test]
async fn lease_body_lives_at_the_documented_key_and_shape() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_234));
    let leases = LeaseStore::new(store.clone(), clock);
    let node = NodeId::from("n1");

    leases
        .create(&node, "10.0.0.13:8080", Incarnation(7))
        .await
        .unwrap();

    assert_eq!(lease_key(&node), "nodes/n1/lease");
    let object = store.get("nodes/n1/lease").await.unwrap().unwrap();
    let json: serde_json::Value = serde_json::from_slice(&object.data).unwrap();
    assert_eq!(json["node"], "n1");
    assert_eq!(json["address"], "10.0.0.13:8080");
    assert_eq!(json["incarnation"], 7);
    assert_eq!(json["counter"], 1);
    assert_eq!(json["written_at_ms"], 1_234);
}

#[tokio::test]
async fn malformed_lease_is_an_error_not_a_panic() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_000));
    let leases = LeaseStore::new(store.clone(), clock);
    let node = NodeId::from("n1");

    store
        .put(&lease_key(&node), b"{ this is not json".to_vec())
        .await
        .unwrap();

    let read_error = leases.read(&node).await.unwrap_err();
    assert!(matches!(read_error, CoordError::Malformed { .. }));
    let renew_error = leases
        .renew(&node, "addr", Incarnation(1))
        .await
        .unwrap_err();
    assert!(matches!(renew_error, CoordError::Malformed { .. }));
}

#[test]
fn staleness_fires_exactly_at_the_boundary() {
    let mut tracker = StalenessTracker::new();
    assert_eq!(tracker.timeout_ms(), STALE_AFTER_MS);
    assert_eq!(STALE_AFTER_MS, 10_000);

    let lease = test_lease("n1", 1, 1);
    assert_eq!(tracker.observe(&lease, 1_000), Liveness::Alive);
    assert_eq!(tracker.observe(&lease, 10_999), Liveness::Alive);
    assert_eq!(tracker.observe(&lease, 11_000), Liveness::Stale);
    assert_eq!(tracker.observe(&lease, 11_001), Liveness::Stale);

    // A counter change is liveness and restarts the window.
    let mut changed = lease.clone();
    changed.counter = 2;
    assert_eq!(tracker.observe(&changed, 11_000), Liveness::Alive);
    assert_eq!(tracker.observe(&changed, 20_999), Liveness::Alive);
    assert_eq!(tracker.observe(&changed, 21_000), Liveness::Stale);

    // A restarted incarnation is immediately live even with a lower counter.
    let mut restarted = changed.clone();
    restarted.incarnation = Incarnation(2);
    restarted.counter = 1;
    assert_eq!(tracker.observe(&restarted, 21_001), Liveness::Alive);
}

#[test]
fn staleness_can_use_a_short_timeout() {
    let mut tracker = StalenessTracker::with_timeout(100);
    let lease = test_lease("n1", 1, 1);
    assert_eq!(tracker.observe(&lease, 0), Liveness::Alive);
    assert_eq!(tracker.observe(&lease, 99), Liveness::Alive);
    assert_eq!(tracker.observe(&lease, 100), Liveness::Stale);
}

#[test]
fn wall_clock_jumps_do_not_affect_staleness() {
    let clock = FakeClock::new(1_700_000_000_000);
    let mut tracker = StalenessTracker::new();
    let lease = test_lease("n1", 1, 1);

    assert_eq!(
        tracker.observe(&lease, clock.monotonic_millis()),
        Liveness::Alive
    );

    // Jump a day forward and back. Only the monotonic input matters, and even a
    // spoofed written_at_ms cannot revive or kill the node.
    clock.jump_wall(86_400_000);
    let mut spoofed = lease.clone();
    spoofed.written_at_ms = u64::MAX;
    assert_eq!(
        tracker.observe(&spoofed, clock.monotonic_millis()),
        Liveness::Alive
    );

    clock.jump_wall(-86_400_000);
    assert_eq!(
        tracker.observe(&lease, clock.monotonic_millis()),
        Liveness::Alive
    );

    clock.advance(10_000);
    assert_eq!(
        tracker.observe(&lease, clock.monotonic_millis()),
        Liveness::Stale
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_ring_writers_retry_and_keep_contiguous_history() {
    let store = Arc::new(MemoryStore::new());
    let ring = Arc::new(RingStore::new(store.clone()));
    ring.create(RingDocument::new(4)).await.unwrap();

    // Both transformations block after their read, forcing both writers to see
    // version 0 before either can compare-and-swap.
    let barrier = Arc::new(Barrier::new(2));

    let spawn_writer = |name: &'static str| {
        let ring = Arc::clone(&ring);
        let barrier = Arc::clone(&barrier);
        tokio::spawn(async move {
            let mut first_call = true;
            ring.update(move |document| {
                if first_call {
                    first_call = false;
                    barrier.wait();
                }
                let mut next = document.clone();
                next.version = Epoch(document.version.0 + 1);
                next.members.push(member(name));
                Ok(next)
            })
            .await
        })
    };

    let writer_a = spawn_writer("n1");
    let writer_b = spawn_writer("n2");
    let (a, b) = tokio::join!(writer_a, writer_b);
    let a = a.unwrap().unwrap();
    let b = b.unwrap().unwrap();

    let mut written_versions = [a.version.0, b.version.0];
    written_versions.sort_unstable();
    assert_eq!(written_versions, [1, 2]);

    let loaded = ring.load().await.unwrap().unwrap();
    assert_eq!(loaded.document.version, Epoch(2));
    let mut ids: Vec<&str> = loaded
        .document
        .members
        .iter()
        .map(|member| member.id.as_ref())
        .collect();
    ids.sort_unstable();
    assert_eq!(ids, ["n1", "n2"]);

    // Both old versions were recorded exactly once (list keys are unique), and
    // the current version is not in history until it is superseded.
    let history = store.list(RING_HISTORY_PREFIX).await.unwrap();
    assert_eq!(history_versions(&history), vec![0, 1]);
    assert!(ring.history(Epoch(2)).await.unwrap().is_none());

    for version in [Epoch(0), Epoch(1)] {
        let body = ring.history(version).await.unwrap().unwrap();
        assert_eq!(body.version, version);
        assert_eq!(body.members.len() as u64, version.0);
    }
}

#[tokio::test]
async fn bad_transform_and_version_skip_write_nothing() {
    let store = Arc::new(MemoryStore::new());
    let ring = RingStore::new(store.clone());
    ring.create(RingDocument::new(4)).await.unwrap();
    let before = ring.load().await.unwrap().unwrap();

    let skip = ring
        .update(|document| {
            let mut next = document.clone();
            next.version = Epoch(document.version.0 + 2);
            Ok(next)
        })
        .await
        .unwrap_err();
    assert!(matches!(
        skip,
        CoordError::RingVersionMismatch {
            expected: 1,
            got: 2
        }
    ));

    let rejected = ring
        .update(|_| Err(CoordError::InvalidRing("operator rejected this".to_owned())))
        .await
        .unwrap_err();
    assert!(matches!(rejected, CoordError::InvalidRing(_)));

    let after = ring.load().await.unwrap().unwrap();
    assert_eq!(after.document, before.document);
    assert_eq!(after.etag, before.etag);
    assert!(store.list(RING_HISTORY_PREFIX).await.unwrap().is_empty());
}

#[tokio::test]
async fn rollback_publishes_history_with_a_fresh_version() {
    let store = Arc::new(MemoryStore::new());
    let ring = RingStore::new(store.clone());
    ring.create(RingDocument::new(4)).await.unwrap();

    ring.update(|document| {
        let mut next = document.clone();
        next.version = Epoch(1);
        next.members.push(member("n1"));
        Ok(next)
    })
    .await
    .unwrap();

    ring.update(|document| {
        let mut next = document.clone();
        next.version = Epoch(2);
        next.members.push(member("n2"));
        Ok(next)
    })
    .await
    .unwrap();

    let rolled_back = ring.rollback(Epoch(0)).await.unwrap();
    assert_eq!(rolled_back.version, Epoch(3));
    assert_eq!(rolled_back.shard_count, 4);
    assert!(rolled_back.members.is_empty());

    let history = store.list(RING_HISTORY_PREFIX).await.unwrap();
    assert_eq!(history_versions(&history), vec![0, 1, 2]);
    assert!(ring.history(Epoch(3)).await.unwrap().is_none());
    assert_eq!(ring.load().await.unwrap().unwrap().document, rolled_back);
}

#[tokio::test]
async fn malformed_ring_is_an_error_not_a_panic() {
    let store = Arc::new(MemoryStore::new());
    store
        .put(RING_KEY, b"{\"version\": \"not a number\"".to_vec())
        .await
        .unwrap();
    let ring = RingStore::new(store);

    assert!(matches!(
        ring.load().await.unwrap_err(),
        CoordError::Malformed { .. }
    ));
    assert!(matches!(
        ring.update(|document| Ok(document.clone()))
            .await
            .unwrap_err(),
        CoordError::Malformed { .. }
    ));
}

#[tokio::test]
async fn watcher_emits_once_per_version_or_etag_change() {
    let store = Arc::new(MemoryStore::new());
    let ring = RingStore::new(store.clone());
    let mut watcher = RingWatcher::new(store.clone());

    assert!(watcher.poll().await.unwrap().is_none());
    assert!(watcher.poll().await.unwrap().is_none());

    ring.create(RingDocument::new(4)).await.unwrap();
    let first = watcher.poll().await.unwrap().unwrap();
    assert_eq!(first.version, Epoch(0));
    assert!(watcher.poll().await.unwrap().is_none());
    assert!(watcher.poll().await.unwrap().is_none());
    assert_eq!(watcher.last_seen_version(), Some(Epoch(0)));

    ring.update(|document| {
        let mut next = document.clone();
        next.version = Epoch(1);
        Ok(next)
    })
    .await
    .unwrap();
    let second = watcher.poll().await.unwrap().unwrap();
    assert_eq!(second.version, Epoch(1));
    let second_etag = watcher.last_seen_etag().unwrap().to_owned();
    assert!(watcher.poll().await.unwrap().is_none());

    // A rewrite with the same version still changes the etag and must be
    // reported, because the stored body may have changed.
    let body = serde_json::to_vec(&second).unwrap();
    store.put(RING_KEY, body).await.unwrap();
    let third = watcher.poll().await.unwrap().unwrap();
    assert_eq!(third.version, Epoch(1));
    assert_ne!(watcher.last_seen_etag().unwrap(), second_etag);
    assert!(watcher.poll().await.unwrap().is_none());
}

#[tokio::test]
async fn controller_acquire_renew_release() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_700_000_000_000));
    let controllers = ControllerLeaseStore::new(store.clone(), clock.clone());
    let n1 = NodeId::from("n1");
    let n2 = NodeId::from("n2");

    let mut lease = controllers
        .acquire(&n1, "10.0.0.1:8080", Incarnation(1))
        .await
        .unwrap();
    assert_eq!(lease.lease().node, n1);
    assert_eq!(lease.lease().counter, 1);

    let held = controllers
        .acquire(&n2, "10.0.0.2:8080", Incarnation(1))
        .await
        .unwrap_err();
    match held {
        CoordError::ControllerHeld { node, .. } => assert_eq!(node, n1),
        other => panic!("expected ControllerHeld, got {other:?}"),
    }

    clock.advance(3_000);
    lease.renew().await.unwrap();
    assert_eq!(lease.lease().counter, 2);
    clock.advance(3_000);
    lease.renew().await.unwrap();
    assert_eq!(lease.lease().counter, 3);
    assert_eq!(controllers.read().await.unwrap().unwrap().counter, 3);

    lease.release().await.unwrap();
    assert!(controllers.read().await.unwrap().is_none());

    let lease = controllers
        .acquire(&n2, "10.0.0.2:8080", Incarnation(1))
        .await
        .unwrap();
    assert_eq!(lease.lease().node, n2);
}

#[tokio::test]
async fn controller_renew_refuses_after_local_timeout_without_writing() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_000));
    let controllers = ControllerLeaseStore::new(store.clone(), clock.clone());
    let node = NodeId::from("n1");

    let mut lease = controllers
        .acquire(&node, "addr", Incarnation(1))
        .await
        .unwrap();

    clock.advance(STALE_AFTER_MS - 1);
    lease.renew().await.unwrap();
    let before = store.get(CONTROLLER_KEY).await.unwrap().unwrap();

    // Exactly at the boundary after the last confirmation the handle must
    // self-fence and leave the stored object untouched.
    clock.advance(STALE_AFTER_MS);
    let error = lease.renew().await.unwrap_err();
    assert!(matches!(error, CoordError::ControllerExpired));

    let after = store.get(CONTROLLER_KEY).await.unwrap().unwrap();
    assert_eq!(after.meta.etag, before.meta.etag);
    assert_eq!(after.data, before.data);
}

#[tokio::test]
async fn controller_stale_takeover_does_not_let_the_old_handle_write() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_000));
    let controllers = ControllerLeaseStore::new(store.clone(), clock.clone());
    let n1 = NodeId::from("n1");
    let n2 = NodeId::from("n2");

    let mut old = controllers
        .acquire(&n1, "10.0.0.1:8080", Incarnation(1))
        .await
        .unwrap();

    // The candidate observes the incumbent's counter as it advances.
    let seen = controllers.poll().await.unwrap().unwrap();
    assert_eq!(seen.counter, 1);
    clock.advance(3_000);
    old.renew().await.unwrap();
    clock.advance(3_000);
    old.renew().await.unwrap();
    let seen = controllers.poll().await.unwrap().unwrap();
    assert_eq!(seen.counter, 3);

    // No change for 10s on the observer's monotonic clock: takeover is allowed.
    clock.advance(STALE_AFTER_MS);
    let mut new = controllers
        .acquire(&n2, "10.0.0.2:8080", Incarnation(1))
        .await
        .unwrap();
    assert_eq!(new.lease().node, n2);
    assert_eq!(new.lease().counter, 1);

    // The old handle's local clock is also past the timeout.
    let error = old.renew().await.unwrap_err();
    assert!(matches!(error, CoordError::ControllerExpired));

    // Releasing a handle that has been taken over must not delete the new
    // holder's lease.
    old.release().await.unwrap();
    assert_eq!(controllers.read().await.unwrap().unwrap().node, n2);

    new.renew().await.unwrap();
    assert_eq!(new.lease().counter, 2);
    new.release().await.unwrap();
    assert!(controllers.read().await.unwrap().is_none());
}

#[tokio::test]
async fn controller_lease_body_lives_at_the_documented_key() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_000));
    let controllers = ControllerLeaseStore::new(store.clone(), clock);
    let node = NodeId::from("n1");

    controllers
        .acquire(&node, "addr", Incarnation(7))
        .await
        .unwrap();
    let object = store.get(CONTROLLER_KEY).await.unwrap().unwrap();
    let parsed: Lease = serde_json::from_slice(&object.data).unwrap();
    assert_eq!(parsed.node, node);
    assert_eq!(parsed.incarnation, Incarnation(7));
    assert_eq!(parsed.counter, 1);
    assert_eq!(history_key(Epoch(0)), "cluster/ring-history/0");
}
