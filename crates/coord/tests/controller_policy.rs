//! Controller-policy tests (issue #6).
//!
//! These use `MemoryStore` and `FakeClock` so elections, lease expiry and ring
//! compare-and-swaps are deterministic. No wall clock is involved in staleness.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use aggbalancer_coord::{
    BalancerChange, BalancerContext, BalancerHook, CONTROLLER_KEY, Controller, ControllerConfig,
    CoordError, LeaseStore, RING_HISTORY_PREFIX, RING_KEY, RingStore, STALE_AFTER_MS, history_key,
};
use aggbalancer_core::{
    Clock, Epoch, FakeClock, Incarnation, Member, MemberState, NodeId, ObjectStore, RingDocument,
    ShardId,
};
use aggbalancer_objstore::MemoryStore;
use async_trait::async_trait;

fn member(name: &str, state: MemberState) -> Member {
    Member {
        id: NodeId::from(name),
        address: format!("10.0.0.9:{name}"),
        weight: 1.0,
        state,
        incarnation: Incarnation(1),
    }
}

fn active(name: &str) -> Member {
    member(name, MemberState::Active)
}

async fn create_ring(store: Arc<MemoryStore>, members: Vec<Member>) -> RingStore {
    let ring = RingStore::new(store);
    let document = RingDocument {
        version: Epoch(0),
        shard_count: 16,
        members,
        ..RingDocument::default()
    };
    ring.create(document).await.unwrap();
    ring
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

async fn create_member_lease(
    leases: &LeaseStore,
    node: &str,
    incarnation: u64,
) -> aggbalancer_coord::Lease {
    leases
        .create(
            &NodeId::from(node),
            format!("10.0.0.9:{node}"),
            Incarnation(incarnation),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn two_candidates_race_exactly_one_leader_and_the_loser_takes_over_later() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_000));
    let ring = create_ring(store.clone(), vec![active("n1"), active("n2")]).await;

    let mut first = Controller::new(
        store.clone(),
        clock.clone(),
        NodeId::from("n1"),
        "10.0.0.1:8080",
        Incarnation(1),
    );
    let mut second = Controller::new(
        store.clone(),
        clock.clone(),
        NodeId::from("n2"),
        "10.0.0.2:8080",
        Incarnation(1),
    );

    let (first_status, second_status) = tokio::join!(first.tick(), second.tick());
    let first_status = first_status.unwrap();
    let second_status = second_status.unwrap();

    let leaders = u8::from(first_status.is_leader) + u8::from(second_status.is_leader);
    assert_eq!(leaders, 1, "exactly one candidate must win the race");
    let first_won = first_status.is_leader;

    // Neither tick has any dead member to act on.
    assert_eq!(
        ring.load().await.unwrap().unwrap().document.version,
        Epoch(0)
    );
    assert!(store.list(RING_HISTORY_PREFIX).await.unwrap().is_empty());

    // The loser observed the winner's lease, so after a full timeout it can
    // take over. Server-side time is the fake monotonic clock.
    clock.advance(STALE_AFTER_MS);
    let takeover = if first_won {
        second.tick().await.unwrap()
    } else {
        first.tick().await.unwrap()
    };
    assert!(takeover.is_leader, "the former loser must take over");

    // The old leader wakes up after the takeover. Its renewal is refused and
    // it must not change the ring.
    let old_status = if first_won {
        first.tick().await.unwrap()
    } else {
        second.tick().await.unwrap()
    };
    assert!(!old_status.is_leader);
    assert!(old_status.lease_renew_failures >= 1);
    assert_eq!(
        ring.load().await.unwrap().unwrap().document.version,
        Epoch(0)
    );
    assert!(store.list(RING_HISTORY_PREFIX).await.unwrap().is_empty());
}

#[tokio::test]
async fn leader_death_is_detected_and_another_takes_over_within_bounded_ticks() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_000));
    let ring = create_ring(store.clone(), vec![active("n1"), active("n2")]).await;

    let mut leader = Controller::new(
        store.clone(),
        clock.clone(),
        NodeId::from("n1"),
        "10.0.0.1:8080",
        Incarnation(1),
    );
    let mut follower = Controller::new(
        store.clone(),
        clock.clone(),
        NodeId::from("n2"),
        "10.0.0.2:8080",
        Incarnation(1),
    );

    assert!(leader.tick().await.unwrap().is_leader);
    assert!(!follower.tick().await.unwrap().is_leader);

    // Kill the leader: it stops renewing. Advance well past the timeout.
    clock.advance(STALE_AFTER_MS + 1);

    let mut took_over = false;
    let mut ticks = 0;
    for _ in 0..5 {
        ticks += 1;
        if follower.tick().await.unwrap().is_leader {
            took_over = true;
            break;
        }
    }

    assert!(
        took_over,
        "takeover must happen within the bounded tick budget"
    );
    assert!(ticks <= 5);
    assert_eq!(
        ring.load().await.unwrap().unwrap().document.version,
        Epoch(0)
    );

    let zombie = leader.tick().await.unwrap();
    assert!(!zombie.is_leader);
    assert!(zombie.lease_renew_failures >= 1);
    assert_eq!(
        ring.load().await.unwrap().unwrap().document.version,
        Epoch(0)
    );
}

#[tokio::test]
async fn dead_member_is_marked_and_removed_exactly_once() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_000));
    let leases = LeaseStore::new(store.clone(), clock.clone());
    create_member_lease(&leases, "n1", 1).await;
    create_member_lease(&leases, "n2", 1).await;

    let ring = create_ring(store.clone(), vec![active("n1"), active("n2")]).await;
    let mut controller = Controller::new(
        store.clone(),
        clock.clone(),
        NodeId::from("n3"),
        "10.0.0.3:8080",
        Incarnation(1),
    );

    // First observation starts every member's staleness timer.
    assert!(controller.tick().await.unwrap().is_leader);
    assert_eq!(
        ring.load().await.unwrap().unwrap().document.version,
        Epoch(0)
    );

    // n1 keeps heartbeating; n2 stops.
    clock.advance(5_000);
    leases
        .renew(&NodeId::from("n1"), "10.0.0.9:n1", Incarnation(1))
        .await
        .unwrap();
    controller.tick().await.unwrap();
    assert_eq!(
        ring.load().await.unwrap().unwrap().document.version,
        Epoch(0)
    );

    clock.advance(5_000);
    leases
        .renew(&NodeId::from("n1"), "10.0.0.9:n1", Incarnation(1))
        .await
        .unwrap();
    let status = controller.tick().await.unwrap();

    // Grace is zero: this reconcile emits the Dead update and then the removal.
    assert_eq!(status.removed_nodes, 1);
    let loaded = ring.load().await.unwrap().unwrap();
    assert_eq!(loaded.document.version, Epoch(2));
    assert_eq!(loaded.document.members.len(), 1);
    assert_eq!(loaded.document.members[0].id, NodeId::from("n1"));
    assert_eq!(loaded.document.members[0].state, MemberState::Active);

    // Version 0 and 1 are in history exactly once; version 2 is current.
    let history = store.list(RING_HISTORY_PREFIX).await.unwrap();
    assert_eq!(history_versions(&history), vec![0, 1]);
    assert_eq!(
        ring.history(Epoch(1)).await.unwrap().unwrap().members[1].state,
        MemberState::Dead
    );

    // Repeated reconciles are no-ops: no duplicate mark, removal or history.
    clock.advance(1_000);
    leases
        .renew(&NodeId::from("n1"), "10.0.0.9:n1", Incarnation(1))
        .await
        .unwrap();
    let status = controller.tick().await.unwrap();
    assert_eq!(status.removed_nodes, 1);
    assert_eq!(
        ring.load().await.unwrap().unwrap().document.version,
        Epoch(2)
    );
    assert_eq!(
        history_versions(&store.list(RING_HISTORY_PREFIX).await.unwrap()),
        vec![0, 1]
    );
}

#[tokio::test]
async fn dead_grace_keeps_member_dead_before_removing_it() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_000));
    let leases = LeaseStore::new(store.clone(), clock.clone());
    create_member_lease(&leases, "n1", 1).await;
    create_member_lease(&leases, "n2", 1).await;

    let ring = create_ring(store.clone(), vec![active("n1"), active("n2")]).await;
    let config = ControllerConfig::default().with_dead_grace_ms(5_000);
    let mut controller = Controller::with_config(
        store.clone(),
        clock.clone(),
        NodeId::from("n3"),
        "10.0.0.3:8080",
        Incarnation(1),
        config,
    );

    controller.tick().await.unwrap();
    clock.advance(5_000);
    leases
        .renew(&NodeId::from("n1"), "10.0.0.9:n1", Incarnation(1))
        .await
        .unwrap();
    controller.tick().await.unwrap();

    clock.advance(5_000);
    leases
        .renew(&NodeId::from("n1"), "10.0.0.9:n1", Incarnation(1))
        .await
        .unwrap();
    let status = controller.tick().await.unwrap();
    assert_eq!(status.removed_nodes, 0, "grace has not elapsed yet");

    let loaded = ring.load().await.unwrap().unwrap();
    assert_eq!(loaded.document.version, Epoch(1));
    assert_eq!(
        loaded.document.member(&NodeId::from("n2")).unwrap().state,
        MemberState::Dead
    );

    clock.advance(5_000);
    leases
        .renew(&NodeId::from("n1"), "10.0.0.9:n1", Incarnation(1))
        .await
        .unwrap();
    let status = controller.tick().await.unwrap();
    assert_eq!(status.removed_nodes, 1);

    let loaded = ring.load().await.unwrap().unwrap();
    assert_eq!(loaded.document.version, Epoch(2));
    assert!(loaded.document.member(&NodeId::from("n2")).is_none());
    assert_eq!(
        history_versions(&store.list(RING_HISTORY_PREFIX).await.unwrap()),
        vec![0, 1]
    );
}

#[tokio::test]
async fn stale_former_leader_wakes_after_takeover_and_cannot_mutate() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_000));
    let leases = LeaseStore::new(store.clone(), clock.clone());
    create_member_lease(&leases, "n1", 1).await;
    create_member_lease(&leases, "n3", 1).await;

    // n3's lease will have been stale on the old leader's monotonic clock at
    // the moment it wakes. An unsafe zombie would mark/remove it.
    let ring = create_ring(store.clone(), vec![active("n1"), active("n3")]).await;

    let mut old_leader = Controller::new(
        store.clone(),
        clock.clone(),
        NodeId::from("n1"),
        "10.0.0.1:8080",
        Incarnation(1),
    );
    let mut new_leader = Controller::new(
        store.clone(),
        clock.clone(),
        NodeId::from("n2"),
        "10.0.0.2:8080",
        Incarnation(1),
    );

    assert!(old_leader.tick().await.unwrap().is_leader);
    assert!(!new_leader.tick().await.unwrap().is_leader);

    clock.advance(STALE_AFTER_MS);
    assert!(new_leader.tick().await.unwrap().is_leader);

    // The new leader starts observing member leases only now, so it does not
    // remove anything yet. The ring version is therefore unchanged.
    assert_eq!(
        ring.load().await.unwrap().unwrap().document.version,
        Epoch(0)
    );

    let zombie = old_leader.tick().await.unwrap();
    assert!(!zombie.is_leader);
    assert!(zombie.lease_renew_failures >= 1);
    assert_eq!(
        ring.load().await.unwrap().unwrap().document.version,
        Epoch(0)
    );
    assert!(store.list(RING_HISTORY_PREFIX).await.unwrap().is_empty());
}

#[tokio::test]
async fn controller_refuses_to_mutate_when_its_lease_was_stolen_without_clock_advance() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_000));
    let leases = LeaseStore::new(store.clone(), clock.clone());
    create_member_lease(&leases, "n1", 1).await;
    create_member_lease(&leases, "n2", 1).await;

    let ring = create_ring(store.clone(), vec![active("n1"), active("n2")]).await;
    let mut controller = Controller::new(
        store.clone(),
        clock.clone(),
        NodeId::from("n1"),
        "10.0.0.1:8080",
        Incarnation(1),
    );
    assert!(controller.tick().await.unwrap().is_leader);

    // Simulate a lost/taken lease at the same local time: another node now owns
    // `cluster/controller`. This isolates the node/incarnation fence from the
    // local-expiry path.
    let stolen = aggbalancer_coord::Lease {
        node: NodeId::from("n2"),
        address: "10.0.0.2:8080".to_owned(),
        incarnation: Incarnation(9),
        counter: 50,
        written_at_ms: clock.wall_millis(),
    };
    store
        .put(CONTROLLER_KEY, serde_json::to_vec(&stolen).unwrap())
        .await
        .unwrap();

    clock.advance(5_000);
    let status = controller.tick().await.unwrap();
    assert!(!status.is_leader);
    assert_eq!(status.lease_renew_failures, 1);
    assert_eq!(
        ring.load().await.unwrap().unwrap().document.version,
        Epoch(0)
    );
    assert!(store.list(RING_HISTORY_PREFIX).await.unwrap().is_empty());
}

#[tokio::test]
async fn without_a_controller_the_ring_and_serving_state_are_untouched() {
    let store = Arc::new(MemoryStore::new());
    let ring = create_ring(store.clone(), vec![active("n1"), active("n2")]).await;
    let manifest_key = "shards/1/manifest";
    let manifest = br#"{"shard":1,"epoch":7,"owner":"n1","state":"owned"}"#.to_vec();
    store.put(manifest_key, manifest.clone()).await.unwrap();

    assert!(store.get(CONTROLLER_KEY).await.unwrap().is_none());

    // The serving path reads the last committed ring and the shard manifest.
    // With no controller lease there is no writer at all.
    let loaded = ring.load().await.unwrap().unwrap();
    assert_eq!(loaded.document.version, Epoch(0));
    assert_eq!(loaded.document.members.len(), 2);
    assert_eq!(
        store.get(manifest_key).await.unwrap().unwrap().data,
        manifest
    );
    assert!(store.list(RING_HISTORY_PREFIX).await.unwrap().is_empty());
}

#[tokio::test]
async fn non_leader_does_not_mutate_ring_or_shard_serving_state() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_000));
    let ring = create_ring(store.clone(), vec![active("n1"), active("n2")]).await;

    // A shard owner's manifest is not the controller's business.
    let manifest_key = "shards/1/manifest";
    let manifest = br#"{"shard":1,"epoch":7,"owner":"n1","state":"owned"}"#.to_vec();
    store.put(manifest_key, manifest.clone()).await.unwrap();

    // Another node already owns the controller lease. With no observation
    // baseline the candidate must not take it over.
    let controllers = aggbalancer_coord::ControllerLeaseStore::new(store.clone(), clock.clone());
    let held = controllers
        .acquire(&NodeId::from("n9"), "10.0.0.9:8080", Incarnation(1))
        .await
        .unwrap();
    assert_eq!(held.lease().node, NodeId::from("n9"));

    let mut candidate = Controller::new(
        store.clone(),
        clock.clone(),
        NodeId::from("n1"),
        "10.0.0.1:8080",
        Incarnation(1),
    );

    for _ in 0..3 {
        let status = candidate.tick().await.unwrap();
        assert!(!status.is_leader);
        assert_eq!(status.removed_nodes, 0);
    }

    assert_eq!(
        ring.load().await.unwrap().unwrap().document.version,
        Epoch(0)
    );
    assert!(store.list(RING_HISTORY_PREFIX).await.unwrap().is_empty());
    assert_eq!(
        store.get(manifest_key).await.unwrap().unwrap().data,
        manifest
    );

    // Even a leader must not touch shard manifests.
    let mut leader = Controller::new(
        store.clone(),
        clock.clone(),
        NodeId::from("n8"),
        "10.0.0.8:8080",
        Incarnation(1),
    );
    held.release().await.unwrap();
    assert!(leader.tick().await.unwrap().is_leader);
    assert_eq!(
        store.get(manifest_key).await.unwrap().unwrap().data,
        manifest
    );
    assert_eq!(
        ring.load().await.unwrap().unwrap().document.version,
        Epoch(0)
    );
}

struct RecordingHook {
    calls: Arc<AtomicUsize>,
    change: std::sync::Mutex<Option<BalancerChange>>,
}

#[async_trait]
impl BalancerHook for RecordingHook {
    async fn balance(
        &self,
        _context: BalancerContext,
    ) -> aggbalancer_coord::Result<Option<BalancerChange>> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        Ok(self.change.lock().expect("hook mutex").take())
    }
}

#[tokio::test]
async fn balancer_hook_runs_every_reconcile_and_applies_its_change_once() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_000));
    let leases = LeaseStore::new(store.clone(), clock.clone());
    create_member_lease(&leases, "n1", 1).await;
    create_member_lease(&leases, "n2", 1).await;

    let ring = create_ring(store.clone(), vec![active("n1"), active("n2")]).await;

    let calls = Arc::new(AtomicUsize::new(0));
    let mut overrides = BTreeMap::new();
    overrides.insert(7 as ShardId, NodeId::from("n1"));
    let hook = RecordingHook {
        calls: calls.clone(),
        change: std::sync::Mutex::new(Some(BalancerChange::overrides(overrides))),
    };
    let mut controller = Controller::with_hook(
        store.clone(),
        clock.clone(),
        NodeId::from("n3"),
        "10.0.0.3:8080",
        Incarnation(1),
        hook,
    );

    controller.tick().await.unwrap();
    clock.advance(5_000);
    leases
        .renew(&NodeId::from("n1"), "10.0.0.9:n1", Incarnation(1))
        .await
        .unwrap();
    controller.tick().await.unwrap();
    clock.advance(5_000);
    leases
        .renew(&NodeId::from("n1"), "10.0.0.9:n1", Incarnation(1))
        .await
        .unwrap();

    let status = controller.tick().await.unwrap();
    assert_eq!(status.removed_nodes, 1);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "the hook runs on every reconcile"
    );

    let loaded = ring.load().await.unwrap().unwrap();
    assert_eq!(loaded.document.version, Epoch(3));
    assert_eq!(loaded.document.overrides.get(&7), Some(&NodeId::from("n1")));

    // The hook still runs, but returns None, so the ring does not change.
    clock.advance(1_000);
    leases
        .renew(&NodeId::from("n1"), "10.0.0.9:n1", Incarnation(1))
        .await
        .unwrap();
    controller.tick().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    assert_eq!(
        ring.load().await.unwrap().unwrap().document.version,
        Epoch(3)
    );

    // mark (v1), remove (v2), balancer override (v3): every old version once.
    assert_eq!(
        history_versions(&store.list(RING_HISTORY_PREFIX).await.unwrap()),
        vec![0, 1, 2]
    );
    for version in [Epoch(0), Epoch(1), Epoch(2)] {
        assert_eq!(
            ring.history(version).await.unwrap().unwrap().version,
            version
        );
    }
    assert!(ring.history(Epoch(3)).await.unwrap().is_none());
    assert_eq!(history_key(Epoch(2)), "cluster/ring-history/2");
}

#[tokio::test]
async fn controller_leaves_a_live_draining_member_draining() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_000));
    let leases = LeaseStore::new(store.clone(), clock.clone());
    create_member_lease(&leases, "n1", 1).await;
    create_member_lease(&leases, "n2", 1).await;

    let ring = create_ring(
        store.clone(),
        vec![active("n1"), member("n2", MemberState::Draining)],
    )
    .await;
    let mut controller = Controller::new(
        store.clone(),
        clock.clone(),
        NodeId::from("n3"),
        "10.0.0.3:8080",
        Incarnation(1),
    );

    controller.tick().await.unwrap();
    clock.advance(5_000);
    leases
        .renew(&NodeId::from("n1"), "10.0.0.9:n1", Incarnation(1))
        .await
        .unwrap();
    leases
        .renew(&NodeId::from("n2"), "10.0.0.9:n2", Incarnation(1))
        .await
        .unwrap();
    controller.tick().await.unwrap();

    let loaded = ring.load().await.unwrap().unwrap();
    assert_eq!(loaded.document.version, Epoch(0));
    assert_eq!(
        loaded.document.member(&NodeId::from("n2")).unwrap().state,
        MemberState::Draining
    );
    assert!(store.get(RING_KEY).await.unwrap().is_some());
}

#[tokio::test]
async fn membership_changes_produce_contiguous_versions_and_correct_history() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_000));
    let leases = LeaseStore::new(store.clone(), clock.clone());
    create_member_lease(&leases, "n1", 1).await;
    create_member_lease(&leases, "n2", 1).await;
    create_member_lease(&leases, "n3", 1).await;

    let ring = create_ring(
        store.clone(),
        vec![active("n1"), active("n2"), active("n3")],
    )
    .await;
    let config = ControllerConfig::default().with_dead_grace_ms(2_000);
    let mut controller = Controller::with_config(
        store.clone(),
        clock.clone(),
        NodeId::from("n9"),
        "10.0.0.9:8080",
        Incarnation(1),
        config,
    );

    controller.tick().await.unwrap();
    clock.advance(5_000);
    leases
        .renew(&NodeId::from("n1"), "10.0.0.9:n1", Incarnation(1))
        .await
        .unwrap();
    controller.tick().await.unwrap();

    clock.advance(5_000);
    leases
        .renew(&NodeId::from("n1"), "10.0.0.9:n1", Incarnation(1))
        .await
        .unwrap();
    // n2 and n3 are both stale now: two separate Dead updates.
    let status = controller.tick().await.unwrap();
    assert_eq!(status.removed_nodes, 0);
    assert_eq!(
        ring.load().await.unwrap().unwrap().document.version,
        Epoch(2)
    );

    clock.advance(2_000);
    leases
        .renew(&NodeId::from("n1"), "10.0.0.9:n1", Incarnation(1))
        .await
        .unwrap();
    // Both Dead members are due: two separate removals.
    let status = controller.tick().await.unwrap();
    assert_eq!(status.removed_nodes, 2);
    assert_eq!(
        ring.load().await.unwrap().unwrap().document.version,
        Epoch(4)
    );

    let history = store.list(RING_HISTORY_PREFIX).await.unwrap();
    assert_eq!(history_versions(&history), vec![0, 1, 2, 3]);
    for version in 0..4 {
        assert_eq!(
            ring.history(Epoch(version)).await.unwrap().unwrap().version,
            Epoch(version)
        );
    }
    assert!(ring.history(Epoch(4)).await.unwrap().is_none());

    // History content is the exact prior body: v0 had all three active, v1/v2
    // record the two transitions to Dead, v3 has only n1 left.
    assert_eq!(
        ring.history(Epoch(0)).await.unwrap().unwrap().members.len(),
        3
    );
    assert_eq!(
        ring.history(Epoch(1)).await.unwrap().unwrap().members[1].state,
        MemberState::Dead
    );
    assert_eq!(
        ring.history(Epoch(2)).await.unwrap().unwrap().members[2].state,
        MemberState::Dead
    );
    let before_last_removal = ring.history(Epoch(3)).await.unwrap().unwrap();
    assert_eq!(before_last_removal.members.len(), 2);
    assert_eq!(
        before_last_removal
            .member(&NodeId::from("n3"))
            .unwrap()
            .state,
        MemberState::Dead
    );
}

#[tokio::test]
async fn malformed_controller_state_is_an_error_not_a_panic() {
    let store = Arc::new(MemoryStore::new());
    let clock = Arc::new(FakeClock::new(1_000));
    store
        .put(RING_KEY, b"{\"version\": \"not a number\"".to_vec())
        .await
        .unwrap();
    let mut controller = Controller::new(
        store.clone(),
        clock,
        NodeId::from("n1"),
        "10.0.0.1:8080",
        Incarnation(1),
    );

    // The controller becomes leader, then reports the malformed ring as an
    // error rather than panicking or writing anything.
    let error = controller.tick().await.unwrap_err();
    assert!(matches!(error, CoordError::Malformed { .. }));
    assert_eq!(
        store.get(RING_KEY).await.unwrap().unwrap().data,
        b"{\"version\": \"not a number\"".to_vec()
    );
}
