//! Load-aware shard balancer.
//!
//! The balancer is a pure decision function with a small amount of state: it is
//! given the current ring document and the latest load reports, and returns a
//! [`BalancerDecision`]. It never mutates the ring. The caller applies the
//! returned overrides through its own ring compare-and-swap, then calls
//! [`Balancer::record_applied`] so the applied-move counter is accurate.
//!
//! ## Load model
//!
//! A shard's cost is the metric selected by
//! [`BalancerSettings::load_metric`] from its owner's report. A node's load is
//! the sum of the costs of the shards placement assigns to it. A shard with no
//! report costs zero, so missing reports degrade gracefully rather than failing
//! the controller.
//!
//! Each node's load is divided by its effective weight (a matching weight rule
//! replaces the member weight, exactly as in placement). The imbalance ratio is
//! the largest absolute deviation of those weighted ratios from their weighted
//! mean, relative to the mean:
//!
//! ```text
//! ratio_i   = load_i / weight_i
//! mean      = sum(load_i) / sum(weight_i)
//! imbalance = max_i |ratio_i - mean| / mean
//! ```
//!
//! A value of `0.15` means the most deviant node is 15% away from its
//! weight-proportional share. The balancer acts only while this is greater than
//! `ring.balancer.imbalance_tolerance`.
//!
//! ## Move selection
//!
//! On each iteration it picks the hottest node, its hottest movable shards, and
//! the least loaded eligible target. A shard is movable only if it is not in
//! `frozen_shards` (which materializes `autobalance: false` and reserves) and
//! not in `shard_pins`. A move is accepted only when it reduces the global
//! imbalance by at least [`BalancerSettings::min_improvement_margin`] and does
//! not make the target hotter than the source was. Moves are also limited by
//! `max_moves_per_minute` and `shard_cooldown_secs` from the ring document.
//! History is kept locally as `(monotonic time, shard, from, to)` records, so a
//! shard cannot be moved again until its cooldown expires.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use aggbalancer_core::{BalancerConfig, Member, NodeId, RingDocument, ShardId};
use aggbalancer_placement::RendezvousPlacement;
use aggbalancer_rules::RuleSet;
use serde::{Deserialize, Serialize};

use crate::error::BalancerError;
use crate::load::{LoadMetric, LoadReport, LoadStore};

/// One minute in monotonic milliseconds.
pub const MINUTE_MS: u64 = 60_000;

/// Default load per unit-weight node-equivalent an autoscaler should target.
pub const DEFAULT_TARGET_UTILISATION: f64 = 0.8;

/// Default absolute imbalance improvement required before a move is proposed.
pub const DEFAULT_MIN_IMPROVEMENT_MARGIN: f64 = 0.01;

/// Default lower bound for [`BalancerDecision::desired_nodes`].
pub const DEFAULT_MIN_DESIRED_NODES: u32 = 1;

/// Configuration knobs that are not part of the ring document.
///
/// Limits written in `ring.balancer` (`max_moves_per_minute`,
/// `shard_cooldown_secs`, `imbalance_tolerance`) always take precedence over
/// anything here; this struct only carries settings the ring does not define.
#[derive(Clone, Debug, PartialEq)]
pub struct BalancerSettings {
    /// Resource metric used to compare nodes.
    pub load_metric: LoadMetric,
    /// Minimum absolute drop in the imbalance ratio required for a move.
    ///
    /// The default is deliberately small but non-zero: without it, a move that
    /// changes nothing could be retried forever.
    pub min_improvement_margin: f64,
    /// Target load per unit-weight node-equivalent. Used to publish
    /// [`BalancerDecision::desired_nodes`].
    ///
    /// A value of `0.8` means "ask the autoscaler for enough unit-weight nodes
    /// that each carries at most 0.8 node-equivalents of load".
    pub target_utilisation: f64,
    /// Lower clamp for [`BalancerDecision::desired_nodes`].
    pub min_desired_nodes: u32,
}

impl Default for BalancerSettings {
    fn default() -> Self {
        Self {
            load_metric: LoadMetric::default(),
            min_improvement_margin: DEFAULT_MIN_IMPROVEMENT_MARGIN,
            target_utilisation: DEFAULT_TARGET_UTILISATION,
            min_desired_nodes: DEFAULT_MIN_DESIRED_NODES,
        }
    }
}

impl BalancerSettings {
    /// Validates the settings. Infallible defaults are already valid.
    pub fn validate(&self) -> Result<(), BalancerError> {
        if !self.min_improvement_margin.is_finite() || self.min_improvement_margin < 0.0 {
            return Err(BalancerError::Config(format!(
                "min_improvement_margin must be finite and non-negative, got {}",
                self.min_improvement_margin
            )));
        }
        if !self.target_utilisation.is_finite() || self.target_utilisation <= 0.0 {
            return Err(BalancerError::Config(format!(
                "target_utilisation must be finite and positive, got {}",
                self.target_utilisation
            )));
        }
        if self.min_desired_nodes == 0 {
            return Err(BalancerError::Config(
                "min_desired_nodes must be at least 1".to_owned(),
            ));
        }
        Ok(())
    }

    #[must_use]
    pub fn with_load_metric(mut self, load_metric: LoadMetric) -> Self {
        self.load_metric = load_metric;
        self
    }

    #[must_use]
    pub fn with_min_improvement_margin(mut self, margin: f64) -> Self {
        self.min_improvement_margin = margin;
        self
    }

    #[must_use]
    pub fn with_target_utilisation(mut self, target_utilisation: f64) -> Self {
        self.target_utilisation = target_utilisation;
        self
    }

    #[must_use]
    pub fn with_min_desired_nodes(mut self, min_desired_nodes: u32) -> Self {
        self.min_desired_nodes = min_desired_nodes;
        self
    }
}

/// One proposed shard move.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Move {
    pub shard: ShardId,
    pub from: NodeId,
    pub to: NodeId,
}

/// A move recorded in the balancer's cooldown history.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct MoveRecord {
    /// Monotonic time supplied to [`Balancer::decide`].
    pub at_ms: u64,
    pub shard: ShardId,
    pub from: NodeId,
    pub to: NodeId,
}

/// What one balancing round decided.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct BalancerDecision {
    /// New overrides to merge into the ring. Existing overrides are untouched.
    pub overrides: BTreeMap<ShardId, NodeId>,
    /// The same moves in selection order (hottest first, deterministic ties).
    pub moves: Vec<Move>,
    /// Scaling signal for an external autoscaler.
    pub desired_nodes: u32,
    /// Imbalance ratio before applying this decision.
    pub imbalance_before: f64,
    /// Imbalance ratio after applying every move in this decision.
    pub imbalance_after: f64,
}

impl BalancerDecision {
    /// Whether this round proposed no moves.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.moves.is_empty()
    }
}

/// Metrics-ready counters for one [`Balancer`].
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct BalancerCounters {
    /// Moves returned by [`Balancer::decide`], including moves the caller has
    /// not applied yet.
    pub moves_proposed: u64,
    /// Moves reported through [`Balancer::record_applied`].
    pub moves_applied: u64,
    /// Imbalance ratio observed by the most recent decision.
    pub imbalance_ratio: f64,
    /// Scaling signal produced by the most recent decision.
    pub desired_nodes: u32,
}

/// A stateful, deterministic load balancer.
///
/// State is limited to move history (for the cooldown and per-minute cap) and
/// counters. The decision itself depends only on the ring, the reports and the
/// history, so identical inputs at an identical monotonic time produce
/// identical decisions.
#[derive(Clone, Debug)]
pub struct Balancer {
    settings: BalancerSettings,
    placement: RendezvousPlacement,
    history: Vec<MoveRecord>,
    counters: BalancerCounters,
}

impl Default for Balancer {
    fn default() -> Self {
        Self::new()
    }
}

impl Balancer {
    /// Creates a balancer with default settings.
    #[must_use]
    pub fn new() -> Self {
        Self {
            settings: BalancerSettings::default(),
            placement: RendezvousPlacement::new(),
            history: Vec::new(),
            counters: BalancerCounters::default(),
        }
    }

    /// Creates a balancer with explicit settings.
    pub fn with_settings(settings: BalancerSettings) -> Result<Self, BalancerError> {
        settings.validate()?;
        Ok(Self {
            settings,
            placement: RendezvousPlacement::new(),
            history: Vec::new(),
            counters: BalancerCounters::default(),
        })
    }

    #[must_use]
    pub fn settings(&self) -> &BalancerSettings {
        &self.settings
    }

    /// Move history, oldest first. Includes moves proposed but not yet applied.
    #[must_use]
    pub fn history(&self) -> &[MoveRecord] {
        &self.history
    }

    /// Metrics-ready counters.
    #[must_use]
    pub fn metrics(&self) -> &BalancerCounters {
        &self.counters
    }

    /// Counts a decision as applied after the caller's ring compare-and-swap
    /// succeeds. Call once per successfully applied decision.
    pub fn record_applied(&mut self, decision: &BalancerDecision) {
        self.counters.moves_applied = self
            .counters
            .moves_applied
            .saturating_add(decision.moves.len() as u64);
    }

    /// Alias for [`decide`](Self::decide) with the same arguments.
    pub fn tick(
        &mut self,
        ring: &RingDocument,
        reports: &[LoadReport],
        now_monotonic_ms: u64,
    ) -> Result<BalancerDecision, BalancerError> {
        self.decide(ring, reports, now_monotonic_ms)
    }

    /// Computes one balancing decision.
    ///
    /// `now_monotonic_ms` must come from the same monotonic clock across calls
    /// (for example [`aggbalancer_core::Clock::monotonic_millis`]). It is used
    /// only for the per-minute cap and per-shard cooldown.
    pub fn decide(
        &mut self,
        ring: &RingDocument,
        reports: &[LoadReport],
        now_monotonic_ms: u64,
    ) -> Result<BalancerDecision, BalancerError> {
        self.settings.validate()?;
        validate_ring_config(&ring.balancer)?;

        let member_ids: Vec<NodeId> = ring.members.iter().map(|m| m.id.clone()).collect();
        let rules = RuleSet::compile(&ring.rules, &member_ids)?;
        let weights = active_weights(ring, &rules)?;
        let assignment = self.placement.assign_with_rules(ring, &rules)?;
        let reports_by_node = index_reports(reports)?;
        let costs = shard_costs(
            ring.shard_count,
            &assignment,
            &reports_by_node,
            self.settings.load_metric,
        );
        let loads = compute_loads(&assignment, &costs, &weights);

        let imbalance_before = imbalance(&loads, &weights);
        let desired_nodes = desired_nodes(&loads, &weights, &self.settings);
        let tolerance = ring.balancer.imbalance_tolerance;
        let cooldown_ms = ring.balancer.shard_cooldown_secs.saturating_mul(1_000);
        let cap = ring.balancer.max_moves_per_minute as usize;
        // Bound history even on rounds that propose nothing.
        prune_history(&mut self.history, now_monotonic_ms, cooldown_ms);
        let recent = recent_move_count(&self.history, now_monotonic_ms);
        let mut budget = cap.saturating_sub(recent);

        let mut trial_loads = loads;
        let mut trial_assignment = assignment;
        let mut moved_shards = BTreeSet::new();
        let mut planned_records: Vec<MoveRecord> = Vec::new();
        let mut planned_moves: Vec<Move> = Vec::new();
        let mut overrides: BTreeMap<ShardId, NodeId> = BTreeMap::new();

        while budget > 0 {
            let current = imbalance(&trial_loads, &weights);
            if current <= tolerance {
                break;
            }

            let ranked = rank_nodes(&trial_loads, &weights);
            let Some((hot, hot_ratio)) = ranked.last().cloned() else {
                break;
            };
            let hot_load = trial_loads.get(&hot).copied().unwrap_or(0.0);

            let mut candidates: Vec<(ShardId, f64)> = (0..ring.shard_count)
                .filter(|shard| trial_assignment.get(*shard as usize) == Some(&hot))
                .filter(|shard| !ring.frozen_shards.contains(shard))
                .filter(|shard| !ring.shard_pins.contains_key(shard))
                .filter(|shard| !moved_shards.contains(shard))
                .filter(|shard| !is_cooling(&self.history, *shard, now_monotonic_ms, cooldown_ms))
                .map(|shard| (shard, costs[shard as usize]))
                .filter(|(_, cost)| *cost > 0.0)
                .collect();

            if candidates.is_empty() {
                break;
            }
            candidates.sort_by(|left, right| {
                right
                    .1
                    .total_cmp(&left.1)
                    .then_with(|| left.0.cmp(&right.0))
            });

            // Ascending weighted ratio, so the first viable target is the least
            // loaded one allowed by placement.
            let targets: Vec<(NodeId, f64)> = ranked
                .iter()
                .filter(|(id, _)| id != &hot)
                .cloned()
                .collect();

            let mut selected: Option<(ShardId, NodeId, f64)> = None;
            'candidate: for (shard, cost) in &candidates {
                for (target, target_ratio) in &targets {
                    // Targets are sorted; once one is at least as hot as the
                    // source there is no colder target left.
                    if *target_ratio >= hot_ratio {
                        break;
                    }
                    let target_load = trial_loads.get(target).copied().unwrap_or(0.0);
                    let target_after = (target_load + cost) / weights[target];
                    // Do not turn the target into the new hotspot: a move that
                    // crosses over is not an improvement in practice.
                    if target_after >= hot_ratio {
                        continue;
                    }

                    let mut candidate_loads = trial_loads.clone();
                    candidate_loads.insert(hot.clone(), (hot_load - cost).max(0.0));
                    candidate_loads.insert(target.clone(), target_load + cost);
                    let after = imbalance(&candidate_loads, &weights);

                    if after < current && after <= current - self.settings.min_improvement_margin {
                        selected = Some((*shard, target.clone(), after));
                        break 'candidate;
                    }
                }
            }

            let Some((shard, target, _after)) = selected else {
                break;
            };

            let cost = costs[shard as usize];
            trial_loads.insert(hot.clone(), (hot_load - cost).max(0.0));
            let target_load = trial_loads.get(&target).copied().unwrap_or(0.0);
            trial_loads.insert(target.clone(), target_load + cost);
            trial_assignment[shard as usize] = target.clone();
            moved_shards.insert(shard);
            overrides.insert(shard, target.clone());
            planned_moves.push(Move {
                shard,
                from: hot.clone(),
                to: target.clone(),
            });
            planned_records.push(MoveRecord {
                at_ms: now_monotonic_ms,
                shard,
                from: hot,
                to: target,
            });
            budget -= 1;
        }

        let imbalance_after = if planned_moves.is_empty() {
            imbalance_before
        } else {
            imbalance(&trial_loads, &weights)
        };

        if !planned_records.is_empty() {
            self.history.extend(planned_records);
            prune_history(&mut self.history, now_monotonic_ms, cooldown_ms);
        }
        self.counters.moves_proposed = self
            .counters
            .moves_proposed
            .saturating_add(planned_moves.len() as u64);
        self.counters.imbalance_ratio = imbalance_before;
        self.counters.desired_nodes = desired_nodes;

        Ok(BalancerDecision {
            overrides,
            moves: planned_moves,
            desired_nodes,
            imbalance_before,
            imbalance_after,
        })
    }

    /// Reads all well-formed reports through `store` and decides.
    ///
    /// Malformed or vanished reports are skipped by
    /// [`LoadStore::list_lenient`]; their shards cost zero this round. This is
    /// the convenient entry point for the controller.
    pub async fn decide_from_store(
        &mut self,
        ring: &RingDocument,
        store: &LoadStore,
        now_monotonic_ms: u64,
    ) -> Result<BalancerDecision, BalancerError> {
        let listing = store.list_lenient().await?;
        self.decide(ring, &listing.reports, now_monotonic_ms)
    }

    /// Reads reports with a caller-supplied [`ObjectStore`](aggbalancer_core::ObjectStore).
    pub async fn decide_from_object_store(
        &mut self,
        ring: &RingDocument,
        store: Arc<dyn aggbalancer_core::ObjectStore>,
        now_monotonic_ms: u64,
    ) -> Result<BalancerDecision, BalancerError> {
        let load_store = LoadStore::new(store);
        self.decide_from_store(ring, &load_store, now_monotonic_ms)
            .await
    }
}

fn validate_ring_config(config: &BalancerConfig) -> Result<(), BalancerError> {
    if !config.imbalance_tolerance.is_finite() || config.imbalance_tolerance < 0.0 {
        return Err(BalancerError::Config(format!(
            "ring.balancer.imbalance_tolerance must be finite and non-negative, got {}",
            config.imbalance_tolerance
        )));
    }
    Ok(())
}

fn active_weights(
    ring: &RingDocument,
    rules: &RuleSet,
) -> Result<BTreeMap<NodeId, f64>, BalancerError> {
    // First active member per id wins, mirroring placement's candidate map.
    let mut members: BTreeMap<&NodeId, &Member> = BTreeMap::new();
    for member in &ring.members {
        if member.state.is_candidate() {
            members.entry(&member.id).or_insert(member);
        }
    }

    let mut weights = BTreeMap::new();
    for (id, member) in members {
        let weight = rules.effective_weight(id).unwrap_or(member.weight);
        if !weight.is_finite() || weight <= 0.0 {
            return Err(BalancerError::Ring(format!(
                "node {id}: effective weight must be finite and positive, got {weight}"
            )));
        }
        weights.insert(id.clone(), weight);
    }
    Ok(weights)
}

fn index_reports(reports: &[LoadReport]) -> Result<BTreeMap<&NodeId, &LoadReport>, BalancerError> {
    let mut by_node: BTreeMap<&NodeId, &LoadReport> = BTreeMap::new();
    for report in reports {
        report.validate()?;
        match by_node.get(&report.node) {
            None => {
                by_node.insert(&report.node, report);
            }
            Some(existing) => {
                if report.incarnation > existing.incarnation {
                    by_node.insert(&report.node, report);
                } else if report.incarnation == existing.incarnation && *existing != report {
                    return Err(BalancerError::DuplicateLoadReport {
                        node: report.node.clone(),
                        incarnation: report.incarnation,
                    });
                }
            }
        }
    }
    Ok(by_node)
}

fn shard_costs(
    shard_count: u32,
    assignment: &[NodeId],
    reports: &BTreeMap<&NodeId, &LoadReport>,
    metric: LoadMetric,
) -> Vec<f64> {
    (0..shard_count)
        .map(|shard| {
            assignment
                .get(shard as usize)
                .and_then(|owner| reports.get(owner))
                .and_then(|report| report.shards.get(&shard))
                .map_or(0.0, |load| metric.cost(load))
        })
        .collect()
}

fn compute_loads(
    assignment: &[NodeId],
    costs: &[f64],
    weights: &BTreeMap<NodeId, f64>,
) -> BTreeMap<NodeId, f64> {
    let mut loads: BTreeMap<NodeId, f64> = weights.keys().map(|id| (id.clone(), 0.0)).collect();
    for (shard, cost) in costs.iter().enumerate() {
        if let Some(owner) = assignment.get(shard)
            && let Some(load) = loads.get_mut(owner)
        {
            *load += cost;
        }
    }
    loads
}

fn imbalance(loads: &BTreeMap<NodeId, f64>, weights: &BTreeMap<NodeId, f64>) -> f64 {
    let total_weight: f64 = weights.values().sum();
    let total_load: f64 = loads.values().sum();
    if total_weight <= 0.0 || total_load <= 0.0 {
        return 0.0;
    }
    let mean = total_load / total_weight;
    if mean <= 0.0 {
        return 0.0;
    }
    let max_deviation = weights
        .keys()
        .map(|id| {
            let ratio = loads.get(id).copied().unwrap_or(0.0) / weights[id];
            (ratio - mean).abs()
        })
        .fold(0.0, f64::max);
    max_deviation / mean
}

/// Nodes ordered by weighted load ascending, ties by id. The hottest node is
/// last and the least loaded is first.
fn rank_nodes(
    loads: &BTreeMap<NodeId, f64>,
    weights: &BTreeMap<NodeId, f64>,
) -> Vec<(NodeId, f64)> {
    let mut ranked: Vec<(NodeId, f64)> = weights
        .keys()
        .map(|id| {
            let ratio = loads.get(id).copied().unwrap_or(0.0) / weights[id];
            (id.clone(), ratio)
        })
        .collect();
    ranked.sort_by(|left, right| {
        left.1
            .total_cmp(&right.1)
            .then_with(|| left.0.cmp(&right.0))
    });
    ranked
}

fn desired_nodes(
    loads: &BTreeMap<NodeId, f64>,
    weights: &BTreeMap<NodeId, f64>,
    settings: &BalancerSettings,
) -> u32 {
    // Weighted node-equivalents: one unit-weight node carrying load `w` costs
    // `w / weight` units. This makes the signal independent of how many nodes
    // happen to be present and sensitive to each node's capacity.
    let units: f64 = weights
        .keys()
        .map(|id| loads.get(id).copied().unwrap_or(0.0) / weights[id])
        .sum();

    let minimum = settings.min_desired_nodes.max(1);
    if !units.is_finite() || units <= 0.0 {
        return minimum;
    }
    let raw = (units / settings.target_utilisation).ceil();
    if !raw.is_finite() || raw >= u32::MAX as f64 {
        return u32::MAX;
    }
    (raw as u32).max(minimum)
}

fn recent_move_count(history: &[MoveRecord], now_ms: u64) -> usize {
    history
        .iter()
        .filter(|record| now_ms.saturating_sub(record.at_ms) < MINUTE_MS)
        .count()
}

fn is_cooling(history: &[MoveRecord], shard: ShardId, now_ms: u64, cooldown_ms: u64) -> bool {
    cooldown_ms > 0
        && history.iter().any(|record| {
            record.shard == shard && now_ms.saturating_sub(record.at_ms) < cooldown_ms
        })
}

fn prune_history(history: &mut Vec<MoveRecord>, now_ms: u64, cooldown_ms: u64) {
    // Keep enough history for both limits. The per-minute cap always needs one
    // minute; the cooldown may need longer.
    let retention = cooldown_ms.max(MINUTE_MS);
    history.retain(|record| now_ms.saturating_sub(record.at_ms) < retention);
}
