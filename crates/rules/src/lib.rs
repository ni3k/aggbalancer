//! Validated declarative rules.
//!
//! [`RuleSet::compile`] validates a slice of [`Rule`]s from the ring document and
//! produces a lookup structure. Compilation is pure: it either returns an error
//! naming the offending rule and field, or a [`RuleSet`] that cannot contain an
//! invalid rule. Nothing is mutated on failure.
//!
//! # Precedence
//!
//! Lookups consider only rules with the requested action (pin, ack, weight,
//! autobalance or reserve). Among those, the **most specific matching rule
//! wins**, where specificity is the number of non-`None` match fields. A rule
//! matching `{tenant, stream}` therefore beats one matching only `{tenant}`.
//! Ties are broken by the **later rule in the document**. Two rules with an
//! identical match and different actions are rejected as a conflict at compile
//! time, so a lookup can never observe two equally specific rules that want to
//! do different things.
//!
//! Missing match fields are wildcards. Defaults when no rule matches are:
//! acknowledgement after upload, autobalance enabled and the member's own
//! weight.

use std::collections::BTreeSet;

use aggbalancer_core::{
    AckMode, Error, NodeId, Pin, Reserve, Rule, RuleMatch, StreamName, TenantId,
};
use chrono::{DateTime, Utc};

/// The five actions a rule may carry. Exactly one is allowed per rule.
#[derive(Clone, Debug, PartialEq)]
pub enum Action {
    /// Restrict the matched tenant/stream to a set of dedicated nodes.
    Pin(BTreeSet<NodeId>),
    /// Acknowledgement mode for the matched tenant/stream.
    Ack(AckMode),
    /// Replacement capacity for the matched node.
    Weight(f64),
    /// Whether the balancer may move the matched tenant's shards.
    Autobalance(bool),
    /// Informational capacity reservation for the matched tenant.
    Reserve(ReserveRule),
}

/// A validated reserve with its timestamps parsed.
#[derive(Clone, Debug, PartialEq)]
pub struct ReserveRule {
    pub tenant: Option<TenantId>,
    pub stream: Option<StreamName>,
    pub nodes: u32,
    /// Inclusive start of the reservation, in UTC.
    pub from: DateTime<Utc>,
    /// Exclusive end of the reservation, in UTC.
    pub until: DateTime<Utc>,
    /// The original RFC 3339 strings, useful for diagnostics and round trips.
    pub from_raw: String,
    pub until_raw: String,
}

#[derive(Clone, Debug)]
struct CompiledRule {
    index: usize,
    matcher: RuleMatch,
    specificity: usize,
    action: Action,
}

/// A validated set of rules with deterministic lookups.
#[derive(Clone, Debug)]
pub struct RuleSet {
    rules: Vec<Rule>,
    entries: Vec<CompiledRule>,
}

impl RuleSet {
    /// Validates `rules` against the known `members`.
    ///
    /// Member references are checked case-sensitively: a pin or weight rule that
    /// names a node absent from the ring is rejected rather than silently
    /// ignored.
    pub fn compile(rules: &[Rule], members: &[NodeId]) -> Result<Self, Error> {
        let member_set: BTreeSet<&NodeId> = members.iter().collect();
        let mut entries = Vec::with_capacity(rules.len());

        for (index, rule) in rules.iter().enumerate() {
            let action = compile_action(index, rule, &member_set)?;
            let specificity = rule_specificity(&rule.matcher);

            if let Some(previous) = entries.iter().find(|previous: &&CompiledRule| {
                previous.matcher == rule.matcher && previous.action != action
            }) {
                return Err(Error::Rule(format!(
                    "rules[{index}]: conflicts with rules[{}] on an identical match with a \
                     different action",
                    previous.index
                )));
            }

            entries.push(CompiledRule {
                index,
                matcher: rule.matcher.clone(),
                specificity,
                action,
            });
        }

        Ok(Self {
            rules: rules.to_vec(),
            entries,
        })
    }

    /// The original, validated rules in document order.
    pub fn rules(&self) -> &[Rule] {
        &self.rules
    }

    /// Number of rules in the set.
    pub fn len(&self) -> usize {
        self.rules.len()
    }

    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    /// The effective weight for `node`, if a weight rule matches it.
    ///
    /// Callers fall back to the member's own weight when this returns `None`.
    pub fn effective_weight(&self, node: &NodeId) -> Option<f64> {
        match &self
            .best(None, None, Some(node), ActionKind::Weight)?
            .action
        {
            Action::Weight(weight) => Some(*weight),
            _ => None,
        }
    }

    /// The pinned node set for a tenant, if a pin rule matches the tenant alone.
    pub fn pinned_nodes(&self, tenant: &TenantId) -> Option<&BTreeSet<NodeId>> {
        self.pinned_for(tenant, None)
    }

    /// The pinned node set for a `(tenant, stream)` pair, if a pin rule matches.
    ///
    /// A stream-specific pin rule takes precedence over a tenant-wide one.
    pub fn pinned_nodes_for(
        &self,
        tenant: &TenantId,
        stream: &StreamName,
    ) -> Option<&BTreeSet<NodeId>> {
        self.pinned_for(tenant, Some(stream))
    }

    fn pinned_for(
        &self,
        tenant: &TenantId,
        stream: Option<&StreamName>,
    ) -> Option<&BTreeSet<NodeId>> {
        match &self
            .best(Some(tenant), stream, None, ActionKind::Pin)?
            .action
        {
            Action::Pin(nodes) => Some(nodes),
            _ => None,
        }
    }

    /// Acknowledgement mode for a `(tenant, stream)` pair. Defaults to upload.
    pub fn ack_mode(&self, tenant: &TenantId, stream: &StreamName) -> AckMode {
        match self.best(Some(tenant), Some(stream), None, ActionKind::Ack) {
            Some(CompiledRule {
                action: Action::Ack(mode),
                ..
            }) => *mode,
            _ => AckMode::Upload,
        }
    }

    /// Whether the balancer may move a tenant's shards. Defaults to `true`.
    pub fn is_autobalanceable(&self, tenant: &TenantId) -> bool {
        self.autobalanceable_for(tenant, None)
    }

    /// Alias for [`RuleSet::is_autobalanceable`].
    pub fn autobalanceable(&self, tenant: &TenantId) -> bool {
        self.is_autobalanceable(tenant)
    }

    /// Stream-aware variant of [`RuleSet::is_autobalanceable`].
    pub fn autobalanceable_for(&self, tenant: &TenantId, stream: Option<&StreamName>) -> bool {
        match self.best(Some(tenant), stream, None, ActionKind::Autobalance) {
            Some(CompiledRule {
                action: Action::Autobalance(enabled),
                ..
            }) => *enabled,
            _ => true,
        }
    }

    /// Reserve rules active at `at` (`from <= at < until`), in document order.
    pub fn active_reserves(&self, at: DateTime<Utc>) -> Vec<&ReserveRule> {
        self.entries
            .iter()
            .filter_map(|entry| match &entry.action {
                Action::Reserve(reserve) if reserve.from <= at && at < reserve.until => {
                    Some(reserve)
                }
                _ => None,
            })
            .collect()
    }

    /// Sum of `reserve.nodes` for all reserves active at `at`.
    pub fn reserved_nodes(&self, at: DateTime<Utc>) -> u32 {
        self.active_reserves(at)
            .into_iter()
            .map(|reserve| reserve.nodes)
            .sum()
    }

    /// Finds the best matching entry for a lookup.
    ///
    /// Entries are scanned in document order; a later rule replaces an earlier
    /// one only when it is at least as specific, which implements "most specific
    /// wins, later rule breaks ties".
    fn best(
        &self,
        tenant: Option<&TenantId>,
        stream: Option<&StreamName>,
        node: Option<&NodeId>,
        kind: ActionKind,
    ) -> Option<&CompiledRule> {
        let mut best: Option<&CompiledRule> = None;
        for entry in &self.entries {
            if ActionKind::of(&entry.action) != Some(kind)
                || !entry.matcher.matches(tenant, stream, node)
            {
                continue;
            }
            if best.is_none_or(|current| entry.specificity >= current.specificity) {
                best = Some(entry);
            }
        }
        best
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ActionKind {
    Pin,
    Ack,
    Weight,
    Autobalance,
    Reserve,
}

impl ActionKind {
    fn of(action: &Action) -> Option<Self> {
        Some(match action {
            Action::Pin(_) => Self::Pin,
            Action::Ack(_) => Self::Ack,
            Action::Weight(_) => Self::Weight,
            Action::Autobalance(_) => Self::Autobalance,
            Action::Reserve(_) => Self::Reserve,
        })
    }
}

fn rule_specificity(matcher: &RuleMatch) -> usize {
    [
        matcher.tenant.is_some(),
        matcher.stream.is_some(),
        matcher.node.is_some(),
    ]
    .into_iter()
    .filter(|set| *set)
    .count()
}

fn compile_action(index: usize, rule: &Rule, members: &BTreeSet<&NodeId>) -> Result<Action, Error> {
    let count = rule.action_count();
    if count != 1 {
        return Err(Error::Rule(format!(
            "rules[{index}]: exactly one action is required, found {count}"
        )));
    }

    if let Some(pin) = &rule.pin {
        validate_matcher_node(index, rule, members)?;
        return compile_pin(index, pin, members);
    }
    if let Some(mode) = rule.ack {
        return Ok(Action::Ack(mode));
    }
    if let Some(weight) = rule.weight {
        validate_matcher_node(index, rule, members)?;
        if !weight.is_finite() || weight <= 0.0 {
            return Err(Error::Rule(format!(
                "rules[{index}].weight: must be finite and positive"
            )));
        }
        return Ok(Action::Weight(weight));
    }
    if let Some(enabled) = rule.autobalance {
        return Ok(Action::Autobalance(enabled));
    }
    if let Some(reserve) = &rule.reserve {
        return compile_reserve(index, reserve, &rule.matcher);
    }

    // `action_count` already ruled this out; keep the error typed rather than
    // panicking if the contract changes.
    Err(Error::Rule(format!(
        "rules[{index}]: exactly one action is required, found 0"
    )))
}

fn validate_matcher_node(
    index: usize,
    rule: &Rule,
    members: &BTreeSet<&NodeId>,
) -> Result<(), Error> {
    if let Some(node) = &rule.matcher.node
        && !members.contains(node)
    {
        return Err(Error::Rule(format!(
            "rules[{index}].match.node: unknown member \"{node}\""
        )));
    }
    Ok(())
}

fn compile_pin(index: usize, pin: &Pin, members: &BTreeSet<&NodeId>) -> Result<Action, Error> {
    if pin.nodes.is_empty() {
        return Err(Error::Rule(format!(
            "rules[{index}].pin.nodes: must not be empty"
        )));
    }

    let mut nodes = BTreeSet::new();
    for node in &pin.nodes {
        if !members.contains(node) {
            return Err(Error::Rule(format!(
                "rules[{index}].pin.nodes: unknown member \"{node}\""
            )));
        }
        if !nodes.insert(node.clone()) {
            return Err(Error::Rule(format!(
                "rules[{index}].pin.nodes: duplicate node \"{node}\""
            )));
        }
    }
    Ok(Action::Pin(nodes))
}

fn compile_reserve(index: usize, reserve: &Reserve, matcher: &RuleMatch) -> Result<Action, Error> {
    if reserve.nodes == 0 {
        return Err(Error::Rule(format!(
            "rules[{index}].reserve.nodes: must be positive"
        )));
    }

    let from = parse_timestamp(index, "reserve.from", &reserve.from)?;
    let until = parse_timestamp(index, "reserve.until", &reserve.until)?;
    if from >= until {
        return Err(Error::Rule(format!(
            "rules[{index}].reserve: from must be before until"
        )));
    }

    Ok(Action::Reserve(ReserveRule {
        tenant: matcher.tenant.clone(),
        stream: matcher.stream.clone(),
        nodes: reserve.nodes,
        from,
        until,
        from_raw: reserve.from.clone(),
        until_raw: reserve.until.clone(),
    }))
}

fn parse_timestamp(index: usize, field: &str, value: &str) -> Result<DateTime<Utc>, Error> {
    DateTime::parse_from_rfc3339(value)
        .map(|parsed| parsed.with_timezone(&Utc))
        .map_err(|error| {
            Error::Rule(format!(
                "rules[{index}].{field}: invalid RFC 3339 timestamp: {error}"
            ))
        })
}
