use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::hash::{Hash, Hasher};

use aggbalancer_core::{
    Error, Member, MemberState, NodeId, Placement, RingDocument, Rule, RuleMatch,
};
use aggbalancer_placement::RendezvousPlacement;

fn member(id: &str, weight: f64) -> Member {
    Member {
        id: NodeId::from(id),
        address: "10.0.0.1:8080".into(),
        weight,
        state: MemberState::Active,
        incarnation: 0.into(),
    }
}

fn ring(shard_count: u32, members: Vec<Member>) -> RingDocument {
    RingDocument {
        shard_count,
        members,
        ..RingDocument::default()
    }
}

fn ring_with_nodes(shard_count: u32, nodes: &[&str]) -> RingDocument {
    ring(
        shard_count,
        nodes.iter().map(|id| member(id, 1.0)).collect(),
    )
}

fn counts(assignment: &[NodeId]) -> BTreeMap<&str, usize> {
    let mut counts = BTreeMap::new();
    for node in assignment {
        *counts.entry(node.0.as_str()).or_insert(0) += 1;
    }
    counts
}

fn assignment_hash(assignment: &[NodeId]) -> u64 {
    // Hashing the Debug bytes makes the determinism check independent of the
    // assignment's in-memory allocation details.
    let bytes = format!("{assignment:?}");
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    bytes.hash(&mut hasher);
    hasher.finish()
}

#[test]
fn removing_a_node_moves_only_that_nodes_shards() {
    let mut doc = ring_with_nodes(1024, &["n1", "n2", "n3", "n4", "n5", "n6", "n7", "n8"]);
    let placement = RendezvousPlacement::new();
    let before = placement.assign(&doc).expect("assign");

    doc.members.retain(|member| member.id != NodeId::from("n4"));
    let after = placement.assign(&doc).expect("assign after removal");

    assert_eq!(before.len(), 1024);
    assert_eq!(after.len(), 1024);
    assert!(!after.contains(&NodeId::from("n4")));

    let mut moved = 0;
    for (shard, (old, new)) in before.iter().zip(&after).enumerate() {
        if old != new {
            moved += 1;
            assert_eq!(
                old,
                &NodeId::from("n4"),
                "shard {shard} moved from {old} even though n4 did not own it"
            );
        }
    }
    assert!(moved > 0, "removing an owner must move its shards");
}

#[test]
fn adding_a_node_takes_roughly_one_nth_of_the_shards() {
    let mut doc = ring_with_nodes(4096, &["n1", "n2", "n3", "n4", "n5", "n6", "n7"]);
    let placement = RendezvousPlacement::new();
    let before = placement.assign(&doc).expect("assign");

    doc.members.push(member("n8", 1.0));
    let after = placement.assign(&doc).expect("assign after addition");

    let n8 = NodeId::from("n8");
    let stolen = before
        .iter()
        .zip(&after)
        .filter(|(old, new)| *old != *new)
        .count();
    let expected = 4096.0 / 8.0;
    assert!(
        (expected * 0.5..=expected * 1.5).contains(&(stolen as f64)),
        "new node took {stolen} shards, expected roughly {expected}"
    );

    for (old, new) in before.iter().zip(&after) {
        if old != new {
            assert_eq!(
                new, &n8,
                "adding a node must only move shards to the new node"
            );
        }
    }
    assert_eq!(counts(&after).get("n8"), Some(&stolen));
}

#[test]
fn shard_share_tracks_weights_within_five_percent() {
    let doc = ring(
        4096,
        vec![member("n1", 1.0), member("n2", 2.0), member("n3", 3.0)],
    );
    let assignment = RendezvousPlacement::new().assign(&doc).expect("assign");
    let counts = counts(&assignment);
    let total_weight = 1.0 + 2.0 + 3.0;

    for (id, weight) in [("n1", 1.0), ("n2", 2.0), ("n3", 3.0)] {
        let actual = *counts.get(id).expect("node present") as f64 / 4096.0;
        let expected = weight / total_weight;
        let relative_error = (actual - expected).abs() / expected;
        assert!(
            relative_error <= 0.05,
            "{id} owns {:.4} of shards, expected {:.4} (relative error {:.2}%)",
            actual,
            expected,
            relative_error * 100.0
        );
    }
}

#[test]
fn assignment_is_deterministic_across_runs() {
    let doc = ring_with_nodes(4096, &["n1", "n2", "n3", "n4", "n5"]);
    let first = RendezvousPlacement::new().assign(&doc).expect("first");
    let second = RendezvousPlacement::new().assign(&doc).expect("second");

    assert_eq!(first, second);
    assert_eq!(assignment_hash(&first), assignment_hash(&second));
    assert_eq!(
        format!("{first:?}").as_bytes(),
        format!("{second:?}").as_bytes()
    );
}

#[test]
fn shard_pins_are_honoured() {
    let mut doc = ring_with_nodes(128, &["n1", "n2", "n3", "n4"]);
    let allowed: BTreeSet<NodeId> = [NodeId::from("n1"), NodeId::from("n2")].into();
    for shard in 10..20 {
        doc.shard_pins
            .insert(shard, allowed.iter().cloned().collect());
    }

    let assignment = RendezvousPlacement::new().assign(&doc).expect("assign");
    for (shard, owner) in assignment.iter().enumerate().take(20).skip(10) {
        assert!(
            allowed.contains(owner),
            "shard {shard} assigned to {owner} despite the pin"
        );
    }
}

#[test]
fn pin_with_no_active_member_is_a_placement_error_naming_the_shard() {
    let mut doc = ring_with_nodes(32, &["n1", "n2"]);
    let mut dead = member("n9", 1.0);
    dead.state = MemberState::Dead;
    doc.members.push(dead);
    doc.shard_pins
        .insert(5, vec![NodeId::from("n9"), NodeId::from("unknown")]);

    let error = RendezvousPlacement::new()
        .assign(&doc)
        .expect_err("pin has no active member");
    assert!(matches!(error, Error::Placement(_)));
    let message = error.to_string();
    assert!(message.contains("shard 5"), "{message}");
    assert!(message.contains("no active member"), "{message}");
}

#[test]
fn valid_overrides_win_and_invalid_overrides_are_ignored() {
    let mut doc = ring_with_nodes(64, &["n1", "n2", "n3"]);
    doc.overrides.insert(7, NodeId::from("n3"));
    let placement = RendezvousPlacement::new();
    let assignment = placement.assign(&doc).expect("assign");
    assert_eq!(assignment[7], NodeId::from("n3"));

    // Override to a dead node is ignored.
    let mut dead = member("n9", 1.0);
    dead.state = MemberState::Dead;
    doc.members.push(dead);
    doc.overrides.insert(8, NodeId::from("n9"));
    // Override to a node that does not exist is ignored.
    doc.overrides.insert(9, NodeId::from("missing"));
    let assignment = placement.assign(&doc).expect("assign with bad overrides");
    assert_ne!(assignment[8], NodeId::from("n9"));
    assert_ne!(assignment[9], NodeId::from("missing"));

    // Override to an active node that the pin disallows is ignored.
    doc.shard_pins
        .insert(10, vec![NodeId::from("n1"), NodeId::from("n2")]);
    doc.overrides.insert(10, NodeId::from("n3"));
    let assignment = placement.assign(&doc).expect("assign with pinned override");
    assert!(assignment[10] == NodeId::from("n1") || assignment[10] == NodeId::from("n2"));
    assert_ne!(assignment[10], NodeId::from("n3"));
}

#[test]
fn every_shard_is_assigned_exactly_once() {
    let doc = ring_with_nodes(512, &["n1", "n2", "n3", "n4", "n5"]);
    let placement = RendezvousPlacement::new();
    let assignment = placement.assign(&doc).expect("assign");
    // The trait implementation is the contract used by the rest of the system.
    let via_trait = <RendezvousPlacement as Placement>::assign(&placement, &doc).expect("trait");
    assert_eq!(assignment, via_trait);
    assert_eq!(assignment.len(), doc.shard_count as usize);

    let active: HashSet<NodeId> = doc.members.iter().map(|m| m.id.clone()).collect();
    for (shard, owner) in assignment.iter().enumerate() {
        assert!(
            active.contains(owner),
            "shard {shard} assigned to non-member {owner}"
        );
    }
    assert_eq!(
        assignment.iter().cloned().collect::<HashSet<_>>().len(),
        active.len()
    );
    assert_eq!(counts(&assignment).values().sum::<usize>(), 512);
}

#[test]
fn empty_candidates_are_a_typed_error_not_a_panic() {
    let mut doc = ring_with_nodes(16, &["n1"]);
    doc.members[0].state = MemberState::Draining;
    let error = RendezvousPlacement::new()
        .assign(&doc)
        .expect_err("no active candidates");
    assert!(matches!(error, Error::Placement(_)));
    assert!(error.to_string().contains("no active candidates"));

    let empty = ring(0, Vec::new());
    assert_eq!(
        RendezvousPlacement::new()
            .assign(&empty)
            .expect("zero shards need no candidates"),
        Vec::<NodeId>::new()
    );
}

#[test]
fn weight_rules_replace_member_weights() {
    let doc = ring_with_nodes(4096, &["n1", "n2", "n3", "n4", "n5"]);
    let placement = RendezvousPlacement::new();
    let baseline_assignment = placement.assign(&doc).expect("assign");
    let baseline = counts(&baseline_assignment);
    let baseline_n3 = *baseline.get("n3").expect("n3");

    let mut weighted = doc.clone();
    weighted.rules.push(Rule {
        matcher: RuleMatch {
            node: Some(NodeId::from("n3")),
            ..RuleMatch::default()
        },
        weight: Some(4.0),
        ..Rule::default()
    });

    let after_assignment = placement.assign(&weighted).expect("assign with rule");
    let after = counts(&after_assignment);
    let after_n3 = *after.get("n3").expect("n3");
    assert!(
        after_n3 > baseline_n3,
        "weight rule did not increase n3's share: {baseline_n3} -> {after_n3}"
    );

    // Other nodes lose the shards n3 gained, so the total stays fixed.
    assert_eq!(after.values().sum::<usize>(), 4096);
}

#[test]
fn invalid_effective_weights_are_typed_placement_errors() {
    for weight in [0.0, -2.0, f64::NAN, f64::INFINITY] {
        let doc = ring(32, vec![member("n1", weight), member("n2", 1.0)]);
        let error = RendezvousPlacement::new()
            .assign(&doc)
            .expect_err("invalid weight");
        assert!(matches!(error, Error::Placement(_)));
        assert!(error.to_string().contains("weight"), "{error}");
    }
}
