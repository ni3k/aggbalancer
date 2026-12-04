//! Invariant records and checkers.
//!
//! The four architecture invariants are checked after every simulation step.
//! The model-level cluster is one source of truth; the real shard runtime is
//! the other, exposed through the same [`InvariantModel`] surface:
//!
//! 1. **Acknowledged events are present** — enforced against the event ledger
//!    and acknowledgement log. [`crate::runtime::RuntimeCluster`] additionally
//!    proves presence by comparing the owner's real
//!    `engine_snapshot_state()` with a clean replay.
//! 2. **No double writer** — enforced from the writer-acceptance ledger. Two
//!    different writer incarnations may not have accepted writes for the same
//!    shard in the same epoch. The model uses the ring epoch; the runtime uses
//!    the real manifest epoch and fenced append errors.
//! 3. **Recovered state equals a clean replay** — the recovered state hash and
//!    the from-scratch replay hash are compared here. The runtime fills them
//!    from `engine_snapshot_state()` and a clean `aggbalancer-plan` engine.
//! 4. **Replay stays within budget** — every takeover records the number of
//!    events and bytes replayed, and this checker compares them with the
//!    configured budget. The runtime uses the real `RecoveryReport`.

use std::collections::{BTreeMap, BTreeSet};

use aggbalancer_core::{Epoch, Incarnation, NodeId, ShardId};

use crate::event::{BatchId, EventId};

/// One acknowledged event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AckRecord {
    pub event: EventId,
    pub shard: ShardId,
    pub node: NodeId,
    pub incarnation: Incarnation,
    pub batch: BatchId,
}

/// A writer is identified by node and incarnation, not just by node id.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct WriterId {
    pub node: NodeId,
    pub incarnation: Incarnation,
}

impl WriterId {
    pub fn new(node: impl Into<NodeId>, incarnation: Incarnation) -> Self {
        Self {
            node: node.into(),
            incarnation,
        }
    }
}

/// One batch accepted by a writer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WriterAccept {
    pub shard: ShardId,
    pub writer: WriterId,
    pub epoch: Epoch,
    pub seq: u64,
    pub events: u64,
}

/// Recovery comparison for one shard takeover.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RecoveryCheck {
    pub shard: ShardId,
    pub epoch: Epoch,
    pub recovered_hash: u64,
    pub clean_replay_hash: u64,
    pub events_replayed: u64,
}

/// Accounting for one takeover's replay.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ReplayRecord {
    pub shard: ShardId,
    pub epoch: Epoch,
    pub at_ms: u64,
    pub events: u64,
    pub bytes: u64,
}

/// The configured replay budget.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReplayBudget {
    pub max_events: u64,
    pub max_bytes: u64,
}

impl ReplayBudget {
    pub const fn new(max_events: u64, max_bytes: u64) -> Self {
        Self {
            max_events,
            max_bytes,
        }
    }

    pub const fn allows(self, events: u64, bytes: u64) -> bool {
        events <= self.max_events && bytes <= self.max_bytes
    }
}

impl Default for ReplayBudget {
    fn default() -> Self {
        // A snapshot every 128 events per shard keeps normal runs well inside
        // this budget. Tests that want to force a violation use a tiny budget.
        Self::new(2_048, 16 * 1024 * 1024)
    }
}

/// The data the invariant checker needs. The model-level implementation is
/// [`crate::model::ModelCluster`]; #16 can supply a real-shard implementation.
pub trait InvariantModel {
    fn ack_records(&self) -> &[AckRecord];

    /// Whether the event is present in durable/model state.
    fn contains_event(&self, event: EventId) -> bool;

    fn writer_accepts(&self) -> &[WriterAccept];

    fn recovery_checks(&self) -> &[RecoveryCheck];

    fn replay_records(&self) -> &[ReplayRecord];
}

/// The four invariants from the architecture document.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum InvariantKind {
    AcknowledgedEventPresent,
    SingleWriterPerEpoch,
    RecoveryMatchesReplay,
    ReplayWithinBudget,
}

impl InvariantKind {
    pub const fn name(self) -> &'static str {
        match self {
            Self::AcknowledgedEventPresent => "acknowledged-event-present",
            Self::SingleWriterPerEpoch => "single-writer-per-epoch",
            Self::RecoveryMatchesReplay => "recovery-matches-replay",
            Self::ReplayWithinBudget => "replay-within-budget",
        }
    }
}

/// Result of one invariant check.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InvariantResult {
    pub kind: InvariantKind,
    pub ok: bool,
    pub detail: String,
}

/// Results of all four checks after a step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InvariantReport {
    pub checks: Vec<InvariantResult>,
}

impl InvariantReport {
    pub fn all_ok(&self) -> bool {
        self.checks.iter().all(|check| check.ok)
    }

    pub fn failures(&self) -> impl Iterator<Item = &InvariantResult> {
        self.checks.iter().filter(|check| !check.ok)
    }

    pub fn failure_for(&self, kind: InvariantKind) -> Option<&InvariantResult> {
        self.checks
            .iter()
            .find(|check| check.kind == kind && !check.ok)
    }

    pub fn result_for(&self, kind: InvariantKind) -> Option<&InvariantResult> {
        self.checks.iter().find(|check| check.kind == kind)
    }
}

/// Checks all four invariants against an [`InvariantModel`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct InvariantChecker {
    pub budget: ReplayBudget,
}

impl InvariantChecker {
    pub const fn new(budget: ReplayBudget) -> Self {
        Self { budget }
    }

    pub fn check<M: InvariantModel + ?Sized>(&self, model: &M) -> InvariantReport {
        InvariantReport {
            checks: vec![
                check_acknowledged_present(model),
                check_single_writer(model),
                check_recovery(model),
                check_replay_budget(model, self.budget),
            ],
        }
    }
}

impl Default for InvariantChecker {
    fn default() -> Self {
        Self::new(ReplayBudget::default())
    }
}

/// An incremental checker for the simulator loop.
///
/// [`InvariantChecker::check`] is the stateless, authoritative check used for
/// final reports and for deliberately broken models. Running it after every one
/// of 10k steps would rescan every acknowledgement and writer accept each time.
/// This checker keeps cursors over the append-only records and therefore costs
/// only the newly appended records per step. It is re-exported so callers with a
/// large live model can use the same optimization.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamingInvariantChecker {
    budget: ReplayBudget,
    ack_seen: usize,
    writer_seen: usize,
    recovery_seen: usize,
    replay_seen: usize,
    missing_acks: Vec<EventId>,
    writers: BTreeMap<(ShardId, Epoch), BTreeSet<WriterId>>,
    writer_violations: Vec<String>,
    recovery_mismatches: Vec<String>,
    replay_violations: Vec<String>,
    max_replay_events: u64,
    max_replay_bytes: u64,
}

impl StreamingInvariantChecker {
    pub fn new(budget: ReplayBudget) -> Self {
        Self {
            budget,
            ack_seen: 0,
            writer_seen: 0,
            recovery_seen: 0,
            replay_seen: 0,
            missing_acks: Vec::new(),
            writers: BTreeMap::new(),
            writer_violations: Vec::new(),
            recovery_mismatches: Vec::new(),
            replay_violations: Vec::new(),
            max_replay_events: 0,
            max_replay_bytes: 0,
        }
    }

    pub fn budget(&self) -> ReplayBudget {
        self.budget
    }

    pub fn check<M: InvariantModel + ?Sized>(&mut self, model: &M) -> InvariantReport {
        let acks = model.ack_records();
        for ack in &acks[self.ack_seen.min(acks.len())..] {
            if !model.contains_event(ack.event) {
                self.missing_acks.push(ack.event);
            }
        }
        self.ack_seen = acks.len();

        let accepts = model.writer_accepts();
        for accept in &accepts[self.writer_seen.min(accepts.len())..] {
            let writers = self
                .writers
                .entry((accept.shard, accept.epoch))
                .or_default();
            writers.insert(accept.writer.clone());
            if writers.len() == 2 {
                let names: Vec<String> = writers
                    .iter()
                    .map(|writer| format!("{}@{}", writer.node, writer.incarnation.0))
                    .collect();
                self.writer_violations.push(format!(
                    "shard {} epoch {}: writers [{}]",
                    accept.shard,
                    accept.epoch.0,
                    names.join(", ")
                ));
            }
        }
        self.writer_seen = accepts.len();

        let recoveries = model.recovery_checks();
        for check in &recoveries[self.recovery_seen.min(recoveries.len())..] {
            if check.recovered_hash != check.clean_replay_hash {
                self.recovery_mismatches.push(format!(
                    "shard {} epoch {}: recovered {:016x} != clean {:016x}",
                    check.shard, check.epoch.0, check.recovered_hash, check.clean_replay_hash
                ));
            }
        }
        self.recovery_seen = recoveries.len();

        let replays = model.replay_records();
        for replay in &replays[self.replay_seen.min(replays.len())..] {
            self.max_replay_events = self.max_replay_events.max(replay.events);
            self.max_replay_bytes = self.max_replay_bytes.max(replay.bytes);
            if !self.budget.allows(replay.events, replay.bytes) {
                self.replay_violations.push(format!(
                    "shard {} replayed {} events / {} bytes",
                    replay.shard, replay.events, replay.bytes
                ));
            }
        }
        self.replay_seen = replays.len();

        InvariantReport {
            checks: vec![
                InvariantResult {
                    kind: InvariantKind::AcknowledgedEventPresent,
                    ok: self.missing_acks.is_empty(),
                    detail: if self.missing_acks.is_empty() {
                        format!("{} acknowledged events present", acks.len())
                    } else {
                        format!(
                            "{} acknowledged event(s) missing from state, first ids {:?}",
                            self.missing_acks.len(),
                            &self.missing_acks[..self.missing_acks.len().min(8)]
                        )
                    },
                },
                InvariantResult {
                    kind: InvariantKind::SingleWriterPerEpoch,
                    ok: self.writer_violations.is_empty(),
                    detail: if self.writer_violations.is_empty() {
                        format!("{} accepted writer batches", accepts.len())
                    } else {
                        format!(
                            "{} double-writer violation(s): {}",
                            self.writer_violations.len(),
                            self.writer_violations.join("; ")
                        )
                    },
                },
                InvariantResult {
                    kind: InvariantKind::RecoveryMatchesReplay,
                    ok: self.recovery_mismatches.is_empty(),
                    detail: if self.recovery_mismatches.is_empty() {
                        format!("{} recovery/replay comparisons match", recoveries.len())
                    } else {
                        format!(
                            "{} recovery mismatch(es): {}",
                            self.recovery_mismatches.len(),
                            self.recovery_mismatches.join("; ")
                        )
                    },
                },
                InvariantResult {
                    kind: InvariantKind::ReplayWithinBudget,
                    ok: self.replay_violations.is_empty(),
                    detail: if self.replay_violations.is_empty() {
                        format!(
                            "{} recovery replay(s), max {} events / {} bytes, budget {} / {}",
                            replays.len(),
                            self.max_replay_events,
                            self.max_replay_bytes,
                            self.budget.max_events,
                            self.budget.max_bytes
                        )
                    } else {
                        format!(
                            "{} replay budget violation(s) (budget {} events / {} bytes): {}",
                            self.replay_violations.len(),
                            self.budget.max_events,
                            self.budget.max_bytes,
                            self.replay_violations.join("; ")
                        )
                    },
                },
            ],
        }
    }
}

impl Default for StreamingInvariantChecker {
    fn default() -> Self {
        Self::new(ReplayBudget::default())
    }
}

fn check_acknowledged_present<M: InvariantModel + ?Sized>(model: &M) -> InvariantResult {
    let missing: Vec<EventId> = model
        .ack_records()
        .iter()
        .filter(|ack| !model.contains_event(ack.event))
        .map(|ack| ack.event)
        .collect();
    if missing.is_empty() {
        InvariantResult {
            kind: InvariantKind::AcknowledgedEventPresent,
            ok: true,
            detail: format!("{} acknowledged events present", model.ack_records().len()),
        }
    } else {
        InvariantResult {
            kind: InvariantKind::AcknowledgedEventPresent,
            ok: false,
            detail: format!(
                "{} acknowledged event(s) missing from state, first ids {:?}",
                missing.len(),
                &missing[..missing.len().min(8)]
            ),
        }
    }
}

fn check_single_writer<M: InvariantModel + ?Sized>(model: &M) -> InvariantResult {
    let mut per_epoch: BTreeMap<(ShardId, Epoch), BTreeSet<WriterId>> = BTreeMap::new();
    for accept in model.writer_accepts() {
        per_epoch
            .entry((accept.shard, accept.epoch))
            .or_default()
            .insert(accept.writer.clone());
    }

    let mut violations = Vec::new();
    for ((shard, epoch), writers) in per_epoch {
        if writers.len() > 1 {
            let names: Vec<String> = writers
                .iter()
                .map(|writer| format!("{}@{}", writer.node, writer.incarnation.0))
                .collect();
            violations.push(format!(
                "shard {shard} epoch {}: writers [{}]",
                epoch.0,
                names.join(", ")
            ));
        }
    }

    if violations.is_empty() {
        InvariantResult {
            kind: InvariantKind::SingleWriterPerEpoch,
            ok: true,
            detail: format!("{} accepted writer batches", model.writer_accepts().len()),
        }
    } else {
        InvariantResult {
            kind: InvariantKind::SingleWriterPerEpoch,
            ok: false,
            detail: format!(
                "{} double-writer violation(s): {}",
                violations.len(),
                violations.join("; ")
            ),
        }
    }
}

fn check_recovery<M: InvariantModel + ?Sized>(model: &M) -> InvariantResult {
    let mismatched: Vec<String> = model
        .recovery_checks()
        .iter()
        .filter(|check| check.recovered_hash != check.clean_replay_hash)
        .map(|check| {
            format!(
                "shard {} epoch {}: recovered {:016x} != clean {:016x}",
                check.shard, check.epoch.0, check.recovered_hash, check.clean_replay_hash
            )
        })
        .collect();

    if mismatched.is_empty() {
        InvariantResult {
            kind: InvariantKind::RecoveryMatchesReplay,
            ok: true,
            detail: format!(
                "{} recovery/replay comparisons match",
                model.recovery_checks().len()
            ),
        }
    } else {
        InvariantResult {
            kind: InvariantKind::RecoveryMatchesReplay,
            ok: false,
            detail: format!(
                "{} recovery mismatch(es): {}",
                mismatched.len(),
                mismatched.join("; ")
            ),
        }
    }
}

fn check_replay_budget<M: InvariantModel + ?Sized>(
    model: &M,
    budget: ReplayBudget,
) -> InvariantResult {
    let mut violations = Vec::new();
    let mut max_events = 0;
    let mut max_bytes = 0;
    for replay in model.replay_records() {
        max_events = max_events.max(replay.events);
        max_bytes = max_bytes.max(replay.bytes);
        if !budget.allows(replay.events, replay.bytes) {
            violations.push(format!(
                "shard {} replayed {} events / {} bytes",
                replay.shard, replay.events, replay.bytes
            ));
        }
    }

    if violations.is_empty() {
        InvariantResult {
            kind: InvariantKind::ReplayWithinBudget,
            ok: true,
            detail: format!(
                "{} recovery replay(s), max {} events / {} bytes, budget {} / {}",
                model.replay_records().len(),
                max_events,
                max_bytes,
                budget.max_events,
                budget.max_bytes
            ),
        }
    } else {
        InvariantResult {
            kind: InvariantKind::ReplayWithinBudget,
            ok: false,
            detail: format!(
                "{} replay budget violation(s) (budget {} events / {} bytes): {}",
                violations.len(),
                budget.max_events,
                budget.max_bytes,
                violations.join("; ")
            ),
        }
    }
}
