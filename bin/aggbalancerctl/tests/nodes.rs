//! Membership tests for `node add` / `node remove`.

use std::sync::Arc;

use aggbalancer_coord::{Lease, LeaseStore, RingStore, lease_key};
use aggbalancer_core::{
    Incarnation, Member, MemberState, NodeId, ObjectStore, RingDocument, Rule, RuleMatch,
    SystemClock,
};
use aggbalancer_manifest::ManifestStore;
use aggbalancer_objstore::MemoryStore;
use aggbalancer_placement::RendezvousPlacement;
use aggbalancerctl::{Command, node_add, node_add_with_options, node_remove, parse_args};

fn store_ref(store: &Arc<MemoryStore>) -> Arc<dyn ObjectStore> {
    store.clone()
}

fn make_member(id: &str, state: MemberState) -> Member {
    Member {
        id: NodeId::from(id),
        address: "10.0.0.1:8080".to_owned(),
        weight: 1.0,
        state,
        incarnation: Incarnation(1),
    }
}

fn active(id: &str) -> Member {
    make_member(id, MemberState::Active)
}

fn draining(id: &str) -> Member {
    make_member(id, MemberState::Draining)
}

async fn seed(store: &Arc<MemoryStore>, shard_count: u32, members: Vec<Member>) {
    let mut document = RingDocument::new(shard_count);
    document.members = members;
    RingStore::new(store_ref(store))
        .create(document)
        .await
        .expect("seed ring");
}

async fn load(store: &Arc<MemoryStore>) -> RingDocument {
    RingStore::new(store_ref(store))
        .load()
        .await
        .expect("load ring")
        .expect("ring exists")
        .document
}

async fn live_lease(store: &Arc<MemoryStore>, id: &str, incarnation: u64) {
    LeaseStore::new(store_ref(store), Arc::new(SystemClock))
        .create(
            &NodeId::from(id),
            "10.0.0.9:8080".to_owned(),
            Incarnation(incarnation),
        )
        .await
        .expect("create lease");
}

fn shards_for(document: &RingDocument, node: &str) -> usize {
    RendezvousPlacement::new()
        .assign(document)
        .expect("placement")
        .iter()
        .filter(|assigned| assigned.0 == node)
        .count()
}

#[tokio::test]
async fn node_add_registers_a_live_node_and_placement_uses_it() {
    let store = Arc::new(MemoryStore::new());
    seed(&store, 64, vec![active("n1")]).await;
    live_lease(&store, "n2", 7).await;

    let before = load(&store).await;
    assert_eq!(shards_for(&before, "n2"), 0);

    let output = node_add(
        store_ref(&store),
        false,
        NodeId::from("n2"),
        "10.0.0.9:8080".to_owned(),
        2.0,
        false,
    )
    .await
    .expect("add node");
    assert!(output.contains("ring version: 0 -> 1"), "{output}");
    assert!(output.contains("weight 2"), "{output}");

    let after = load(&store).await;
    let member = after.member(&NodeId::from("n2")).expect("member exists");
    assert_eq!(member.state, MemberState::Active);
    assert_eq!(member.incarnation, Incarnation(7));
    assert_eq!(member.weight, 2.0);

    let received = shards_for(&after, "n2");
    assert!(received > 0, "new node should receive shards");
    assert!(
        received > 32,
        "weight 2 of 3 should receive more than half, got {received}"
    );
}

#[tokio::test]
async fn node_add_requires_a_live_lease_unless_forced() {
    let store = Arc::new(MemoryStore::new());
    seed(&store, 16, vec![active("n1")]).await;
    let before = load(&store).await;

    let error = node_add(
        store_ref(&store),
        false,
        NodeId::from("n2"),
        "10.0.0.9:8080".to_owned(),
        1.0,
        false,
    )
    .await
    .expect_err("missing lease must fail");
    assert!(error.to_string().contains("no lease"), "{error}");
    assert_eq!(load(&store).await, before, "ring must be unchanged");

    // A stale lease is also refused, but --force allows a controlled bootstrap.
    let stale = Lease {
        node: NodeId::from("n3"),
        address: "10.0.0.10:8080".to_owned(),
        incarnation: Incarnation(9),
        counter: 1,
        written_at_ms: 0,
    };
    store
        .put(
            &lease_key(&NodeId::from("n3")),
            serde_json::to_vec(&stale).unwrap(),
        )
        .await
        .unwrap();

    let error = node_add(
        store_ref(&store),
        false,
        NodeId::from("n3"),
        "10.0.0.10:8080".to_owned(),
        1.0,
        false,
    )
    .await
    .expect_err("stale lease must fail");
    assert!(error.to_string().contains("old"), "{error}");

    node_add(
        store_ref(&store),
        false,
        NodeId::from("n3"),
        "10.0.0.10:8080".to_owned(),
        1.0,
        true,
    )
    .await
    .expect("forced add");
    assert_eq!(
        load(&store)
            .await
            .member(&NodeId::from("n3"))
            .unwrap()
            .incarnation,
        Incarnation(9)
    );
}

#[tokio::test]
async fn node_remove_requires_drain_and_no_owned_manifests() {
    let store = Arc::new(MemoryStore::new());
    seed(&store, 16, vec![active("n1"), draining("n2")]).await;

    let error = node_remove(store_ref(&store), false, NodeId::from("n1"))
        .await
        .expect_err("active node must not be removed");
    assert!(error.to_string().contains("drain"), "{error}");

    let manifests = ManifestStore::new((*store).clone());
    manifests
        .claim(7u32, NodeId::from("n2"), Incarnation(1))
        .await
        .expect("claim shard");

    let error = node_remove(store_ref(&store), false, NodeId::from("n2"))
        .await
        .expect_err("owned shard must block removal");
    assert!(error.to_string().contains("still owns 1 shard"), "{error}");

    manifests
        .release(7u32, NodeId::from("n2"), Incarnation(1))
        .await
        .expect("release shard");

    let output = node_remove(store_ref(&store), false, NodeId::from("n2"))
        .await
        .expect("remove drained node");
    assert!(output.contains("removed"), "{output}");
    assert!(load(&store).await.member(&NodeId::from("n2")).is_none());
}

#[tokio::test]
async fn node_remove_refuses_rules_that_reference_the_node() {
    let store = Arc::new(MemoryStore::new());
    seed(&store, 16, vec![active("n1"), draining("n2")]).await;
    RingStore::new(store_ref(&store))
        .update(|current| {
            let mut next = current.clone();
            next.version = aggbalancer_core::Epoch(current.version.0 + 1);
            next.rules.push(Rule {
                matcher: RuleMatch {
                    node: Some(NodeId::from("n2")),
                    ..RuleMatch::default()
                },
                weight: Some(2.0),
                ..Rule::default()
            });
            Ok(next)
        })
        .await
        .expect("add rule");

    let error = node_remove(store_ref(&store), false, NodeId::from("n2"))
        .await
        .expect_err("referenced node must be kept");
    assert!(error.to_string().contains("rules[0].match.node"), "{error}");
}

#[tokio::test]
async fn adding_nodes_parses_flags_and_survives_concurrent_cas() {
    let invocation = parse_args(&[
        "node".to_owned(),
        "add".to_owned(),
        "n2".to_owned(),
        "10.0.0.9:8080".to_owned(),
        "--weight".to_owned(),
        "2.5".to_owned(),
        "--force".to_owned(),
    ])
    .expect("parse add");
    assert_eq!(
        invocation.command,
        Command::NodeAdd {
            node: NodeId::from("n2"),
            address: "10.0.0.9:8080".to_owned(),
            weight: 2.5,
            force: true,
        }
    );

    let store = Arc::new(MemoryStore::new());
    seed(&store, 32, vec![active("n1")]).await;
    live_lease(&store, "n2", 2).await;
    live_lease(&store, "n3", 3).await;

    let a = tokio::spawn(node_add_with_options(
        store_ref(&store),
        false,
        NodeId::from("n2"),
        "10.0.0.9:8080".to_owned(),
        1.0,
        false,
    ));
    let b = tokio::spawn(node_add_with_options(
        store_ref(&store),
        false,
        NodeId::from("n3"),
        "10.0.0.10:8080".to_owned(),
        1.0,
        false,
    ));
    a.await.expect("join a").expect("add n2");
    b.await.expect("join b").expect("add n3");

    let document = load(&store).await;
    assert_eq!(document.members.len(), 3);
    assert_eq!(document.version.0, 2);
    assert!(document.member(&NodeId::from("n2")).is_some());
    assert!(document.member(&NodeId::from("n3")).is_some());
}
