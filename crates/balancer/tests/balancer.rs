//! Behavioural tests for the load-aware balancer.

use std::collections::{BTreeMap, BTreeSet};

use aggbalancer_balancer::{
    Balancer, BalancerDecision, BalancerError, BalancerSettings, LoadMetric, LoadReport, ShardLoad,
};
use aggbalancer_core::{
    BalancerConfig, Incarnation, Member, MemberState, NodeId, RingDocument, ShardId,
};
use aggbalancer_placement::RendezvousPlacement;

fn node(id: &str) -> NodeId {
    NodeId(id.to_owned())
}

fn member(id: &str, weight: f64) -> Member {
    Member {
        id: node(id),
        address: String::new(),
        weight,
        state: MemberState::Active,
        incarnation: Incarnation(1),
    }
}

fn ring(nodes: &[(&str, f64)], shard_count: u32) -> RingDocument {
    let mut ring = RingDocument::new(shard_count);
    ring.members = nodes
        .iter()
        .map(|(id, weight)| member(id, *weight))
        .collect();
    ring
}

fn events_settings() -> BalancerSettings {
    BalancerSettings {
        load_metric: LoadMetric::EventsPerSecond,
        ..BalancerSettings::default()
    }
}

/// Builds one report per active node, putting every shard's cost on its current
/// placement owner. This is what a real round of reports looks like after the
/// previous overrides take effect.
fn reports_for(ring: &RingDocument, costs: &[f64]) -> Vec<LoadReport> {
    let assignment = RendezvousPlacement::new()
        .assign(ring)
        .expect("placement succeeds");

    let mut by_node: BTreeMap<NodeId, BTreeMap<ShardId, ShardLoad>> = BTreeMap::new();
    for member in &ring.members {
        if member.state == MemberState::Active {
            by_node.entry(member.id.clone()).or_default();
        }
    }
    for (shard, cost) in costs.iter().enumerate() {
        let owner = &assignment[shard];
        by_node.get_mut(owner).expect("owner is active").insert(
            shard as ShardId,
            ShardLoad {
                events_per_s: *cost,
                ..ShardLoad::default()
            },
        );
    }

    by_node
        .into_iter()
        .map(|(node, shards)| LoadReport {
            node,
            incarnation: Incarnation(1),
            window_ms: 10_000,
            shards,
        })
        .collect()
}

fn apply(ring: &mut RingDocument, decision: &BalancerDecision) {
    for (shard, owner) in &decision.overrides {
        ring.overrides.insert(*shard, owner.clone());
    }
}

/// Four nodes with eight equal-cost shards, six of them pinned to `n0` with an
/// override. The resulting imbalance is 2.0 (weighted ratios 6, 1, 1, 0 against
/// a mean of 2).
fn skewed_ring() -> RingDocument {
    let mut ring = ring(&[("n0", 1.0), ("n1", 1.0), ("n2", 1.0), ("n3", 1.0)], 8);
    ring.balancer = BalancerConfig {
        max_moves_per_minute: 100,
        shard_cooldown_secs: 0,
        imbalance_tolerance: 0.15,
    };
    for shard in 0..6 {
        ring.overrides.insert(shard, node("n0"));
    }
    ring.overrides.insert(6, node("n1"));
    ring.overrides.insert(7, node("n2"));
    ring
}

const EQUAL_COSTS: [f64; 8] = [1.0; 8];

#[test]
fn skewed_workload_converges_and_then_stops_moving() {
    let mut ring = skewed_ring();
    // One move per round so convergence is observed over repeated rounds.
    ring.balancer.max_moves_per_minute = 1;
    let costs = EQUAL_COSTS;
    let mut balancer = Balancer::with_settings(events_settings()).expect("settings");
    let mut now = 0u64;
    let mut applied = 0usize;

    for _ in 0..10 {
        let reports = reports_for(&ring, &costs);
        let decision = balancer.decide(&ring, &reports, now).expect("decide");
        if decision.moves.is_empty() {
            break;
        }
        assert!(
            decision.imbalance_after < decision.imbalance_before,
            "each decision must improve the imbalance"
        );
        applied += decision.moves.len();
        assert_eq!(decision.overrides.len(), decision.moves.len());
        apply(&mut ring, &decision);
        now += 60_000;
    }

    assert!(applied > 0, "the skewed ring should need moves");

    let reports = reports_for(&ring, &costs);
    let decision = balancer.decide(&ring, &reports, now).expect("decide");
    assert!(
        decision.moves.is_empty(),
        "a balanced ring must not produce more moves: {decision:?}"
    );
    assert!(
        decision.imbalance_before <= 0.15 + 1e-9,
        "expected convergence below tolerance, got {}",
        decision.imbalance_before
    );
    assert_eq!(decision.imbalance_after, decision.imbalance_before);
}

#[test]
fn frozen_and_pinned_shards_never_move() {
    let mut ring = skewed_ring();
    ring.frozen_shards.extend([0, 1]);
    ring.shard_pins.insert(2, vec![node("n0"), node("n3")]);
    ring.shard_pins.insert(3, vec![node("n0"), node("n3")]);
    let costs = EQUAL_COSTS;
    let mut balancer = Balancer::with_settings(events_settings()).expect("settings");
    let mut now = 0u64;

    for _ in 0..5 {
        let reports = reports_for(&ring, &costs);
        let decision = balancer.decide(&ring, &reports, now).expect("decide");
        for shard in [0, 1, 2, 3] {
            assert!(
                !decision.overrides.contains_key(&shard),
                "shard {shard} is frozen or pinned and must not move: {decision:?}"
            );
        }
        if decision.moves.is_empty() {
            break;
        }
        apply(&mut ring, &decision);
        now += 60_000;
    }

    let assignment = RendezvousPlacement::new()
        .assign(&ring)
        .expect("placement succeeds");
    for shard in [0usize, 1, 2, 3] {
        assert_eq!(assignment[shard], node("n0"));
    }
}

#[test]
fn per_minute_cap_is_enforced_on_a_rolling_window() {
    let mut ring = skewed_ring();
    ring.balancer.max_moves_per_minute = 2;
    let costs = EQUAL_COSTS;
    let reports = reports_for(&ring, &costs);
    let mut balancer = Balancer::with_settings(events_settings()).expect("settings");

    let first = balancer.decide(&ring, &reports, 0).expect("decide");
    assert_eq!(first.moves.len(), 2);
    assert_eq!(balancer.metrics().moves_proposed, 2);

    assert!(
        balancer
            .decide(&ring, &reports, 1_000)
            .expect("decide")
            .moves
            .is_empty()
    );
    assert!(
        balancer
            .decide(&ring, &reports, 59_999)
            .expect("decide")
            .moves
            .is_empty()
    );

    let after_window = balancer.decide(&ring, &reports, 60_000).expect("decide");
    assert!(!after_window.moves.is_empty());

    balancer.record_applied(&first);
    assert_eq!(balancer.metrics().moves_applied, 2);
}

#[test]
fn per_shard_cooldown_is_enforced_and_expires() {
    let mut ring = skewed_ring();
    ring.balancer.max_moves_per_minute = 100;
    ring.balancer.shard_cooldown_secs = 300;
    let costs = EQUAL_COSTS;
    let reports = reports_for(&ring, &costs);
    let mut balancer = Balancer::with_settings(events_settings()).expect("settings");

    let first = balancer.decide(&ring, &reports, 0).expect("decide");
    assert!(!first.moves.is_empty());
    let moved: BTreeSet<ShardId> = first.moves.iter().map(|movement| movement.shard).collect();

    // Same (not yet applied) inputs inside the cooldown. The same shards must not
    // be proposed again, although other shards on the hot node may be.
    let cooling = balancer.decide(&ring, &reports, 299_000).expect("decide");
    for movement in &cooling.moves {
        assert!(
            !moved.contains(&movement.shard),
            "shard {} was moved again inside its cooldown: {cooling:?}",
            movement.shard
        );
    }

    // At exactly the cooldown boundary the shards are eligible again.
    let expired = balancer.decide(&ring, &reports, 300_000).expect("decide");
    assert!(
        expired
            .moves
            .iter()
            .any(|movement| moved.contains(&movement.shard)),
        "expected a previously moved shard to become eligible again: {expired:?}"
    );
}

#[test]
fn a_move_that_does_not_improve_by_the_margin_is_skipped() {
    let ring = skewed_ring();
    let costs = EQUAL_COSTS;
    let reports = reports_for(&ring, &costs);

    let mut strict = Balancer::with_settings(BalancerSettings {
        min_improvement_margin: 10.0,
        ..events_settings()
    })
    .expect("settings");
    let skipped = strict.decide(&ring, &reports, 0).expect("decide");
    assert!(skipped.is_empty());
    assert!(skipped.overrides.is_empty());
    assert!(skipped.imbalance_before > 0.15);

    let mut permissive = Balancer::with_settings(BalancerSettings {
        min_improvement_margin: 0.0,
        ..events_settings()
    })
    .expect("settings");
    let moved = permissive.decide(&ring, &reports, 0).expect("decide");
    assert!(!moved.is_empty());
    assert!(moved.imbalance_after < moved.imbalance_before);
}

#[test]
fn desired_nodes_tracks_total_load_and_weight() {
    let costs = [1.0; 8];

    let mut unit = ring(&[("n0", 1.0), ("n1", 1.0)], 8);
    for shard in 0..8 {
        unit.overrides.insert(shard, node("n0"));
    }
    let unit_reports = reports_for(&unit, &costs);
    let settings = BalancerSettings {
        target_utilisation: 0.5,
        ..events_settings()
    };
    let mut balancer = Balancer::with_settings(settings.clone()).expect("settings");
    let unit_decision = balancer.decide(&unit, &unit_reports, 0).expect("decide");
    // 8 units of load / 0.5 target = 16 desired unit-weight nodes.
    assert_eq!(unit_decision.desired_nodes, 16);

    let mut heavy = ring(&[("n0", 2.0), ("n1", 1.0)], 8);
    for shard in 0..8 {
        heavy.overrides.insert(shard, node("n0"));
    }
    let heavy_reports = reports_for(&heavy, &costs);
    let mut balancer = Balancer::with_settings(settings.clone()).expect("settings");
    let heavy_decision = balancer.decide(&heavy, &heavy_reports, 0).expect("decide");
    // The weight-2 owner contributes half as many node-equivalents.
    assert_eq!(heavy_decision.desired_nodes, 8);

    let doubled_costs = [2.0; 8];
    let doubled_reports = reports_for(&unit, &doubled_costs);
    let mut balancer = Balancer::with_settings(settings).expect("settings");
    let doubled = balancer.decide(&unit, &doubled_reports, 0).expect("decide");
    assert_eq!(doubled.desired_nodes, 32);
}

#[test]
fn missing_reports_cost_zero_and_malformed_values_are_typed_errors() {
    let ring = skewed_ring();
    let costs = EQUAL_COSTS;
    let mut balancer = Balancer::with_settings(events_settings()).expect("settings");

    let empty = balancer
        .decide(&ring, &[], 0)
        .expect("missing reports are fine");
    assert!(empty.is_empty());
    assert_eq!(empty.imbalance_before, 0.0);
    assert_eq!(empty.desired_nodes, 1);

    let reports = reports_for(&ring, &costs);
    let mut without_hot = reports.clone();
    without_hot.retain(|report| report.node != node("n0"));
    let decision = balancer
        .decide(&ring, &without_hot, 0)
        .expect("a missing report costs zero");
    assert!(decision.is_empty());

    let mut malformed = reports;
    let report = malformed
        .iter_mut()
        .find(|report| !report.shards.is_empty())
        .expect("a report with shards");
    let shard = *report.shards.keys().next().expect("a shard");
    report.shards.get_mut(&shard).unwrap().events_per_s = f64::NAN;
    match balancer.decide(&ring, &malformed, 0) {
        Err(BalancerError::InvalidLoadValue { field, .. }) => {
            assert_eq!(field, "events_per_s");
        }
        other => panic!("expected a typed load-value error, got {other:?}"),
    }
}

#[test]
fn decisions_are_deterministic_for_the_same_inputs() {
    let ring = skewed_ring();
    let costs = EQUAL_COSTS;
    let reports = reports_for(&ring, &costs);

    let mut first = Balancer::with_settings(events_settings()).expect("settings");
    let first_decision = first.decide(&ring, &reports, 1_234).expect("decide");

    let mut second = Balancer::with_settings(events_settings()).expect("settings");
    let second_decision = second.decide(&ring, &reports, 1_234).expect("decide");
    assert_eq!(first_decision, second_decision);

    let mut reversed = reports.clone();
    reversed.reverse();
    let mut third = Balancer::with_settings(events_settings()).expect("settings");
    let third_decision = third.decide(&ring, &reversed, 1_234).expect("decide");
    assert_eq!(first_decision, third_decision);

    let override_map: BTreeMap<ShardId, NodeId> = first_decision
        .moves
        .iter()
        .map(|movement| (movement.shard, movement.to.clone()))
        .collect();
    assert_eq!(first_decision.overrides, override_map);
}
