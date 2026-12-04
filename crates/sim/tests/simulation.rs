//! Required simulation tests.
//!
//! Run with:
//!
//! ```sh
//! CARGO_TARGET_DIR=/tmp/opencode/target-sim cargo test -p aggbalancer-sim
//! ```

use std::collections::BTreeSet;

use aggbalancer_core::{AckMode, Epoch, Incarnation, NodeId, StreamName, TenantId, shard_for};
use aggbalancer_objstore::Operation;
use aggbalancer_sim::{
    AckRecord, ClientBatch, ClusterModel, FaultKind, InvariantChecker, InvariantKind,
    InvariantModel, ModelCluster, ModelConfig, ReplayBudget, Scenario, ScenarioConfig,
    WriterAccept, WriterId,
};

const SEED: u64 = 0x5EED_0019;
const NODE_A: &str = "n1";
const NODE_B: &str = "n2";

fn node(name: &str) -> NodeId {
    NodeId(name.to_owned())
}

#[tokio::test]
async fn no_fault_ten_thousand_steps_holds_all_invariants() {
    let report = Scenario::new(SEED)
        .with_events(10_000)
        .run()
        .await
        .expect("scenario runs");

    assert_eq!(report.steps, 10_000);
    assert_eq!(report.events_acked, 10_000);
    assert_eq!(report.events_accepted, 10_000);
    assert_eq!(report.events_duplicate, 0);
    assert_eq!(report.events_dropped, 0);
    assert_eq!(report.late_dropped, 0);
    assert_eq!(report.faults_applied, 0);
    assert!(
        report.all_invariants_hold(),
        "invariant failure: {:?}",
        report.invariant_report
    );
    for kind in [
        InvariantKind::AcknowledgedEventPresent,
        InvariantKind::SingleWriterPerEpoch,
        InvariantKind::RecoveryMatchesReplay,
        InvariantKind::ReplayWithinBudget,
    ] {
        assert!(
            report
                .invariant_report
                .result_for(kind)
                .expect("invariant checked")
                .ok,
            "{} did not hold: {:?}",
            kind.name(),
            report.invariant_report.result_for(kind)
        );
    }
}

async fn run_fault_scenario(fault: FaultKind) -> aggbalancer_sim::SimReport {
    let report = Scenario::new(SEED)
        .with_events(600)
        .with_fault_at(1_000, fault)
        .run()
        .await
        .expect("fault scenario runs");
    assert!(
        report.all_invariants_hold(),
        "invariant failure: {:?}",
        report.invariant_report
    );
    assert!(
        report.faults_applied > 0,
        "fault log must be non-empty: {report:?}"
    );
    report
}

#[tokio::test]
async fn node_crash_fault_holds_invariants() {
    let report = run_fault_scenario(FaultKind::NodeCrash {
        node: node(NODE_A),
        dead_after_ms: 100,
    })
    .await;
    assert!(report.events_accepted > 0);
    assert!(report.events_acked > 0);
}

#[tokio::test]
async fn zombie_fault_holds_invariants() {
    let report = run_fault_scenario(FaultKind::ZombieNode {
        node: node(NODE_B),
        dead_after_ms: 100,
        wake_after_ms: 500,
    })
    .await;
    assert!(report.events_accepted > 0);
    // The zombie is fenced when it wakes and tries its old incarnation.
    assert!(
        report.fenced_writes > 0,
        "zombie wake should exercise fencing: {report:?}"
    );
}

#[tokio::test]
async fn controller_crash_fault_holds_invariants() {
    let report = run_fault_scenario(FaultKind::ControllerCrash {
        takeover_after_ms: 100,
    })
    .await;
    assert!(report.events_accepted > 0);
}

#[tokio::test]
async fn store_outage_fault_holds_invariants() {
    let report = run_fault_scenario(FaultKind::StoreOutage { duration_ms: 400 }).await;
    assert!(
        report.store_failures > 0,
        "outage should fail object-store operations: {report:?}"
    );
    assert!(
        report.ack_failures > 0,
        "upload-ack batches during the outage should not be acknowledged: {report:?}"
    );
}

#[tokio::test]
async fn lost_response_fault_holds_invariants() {
    let report = run_fault_scenario(FaultKind::LostResponse {
        operation: Operation::Put,
        count: 3,
    })
    .await;
    assert!(
        report.lost_responses > 0,
        "expected at least one committed-but-unacknowledged write: {report:?}"
    );
}

#[tokio::test]
async fn duplicate_retry_fault_holds_invariants() {
    let report = run_fault_scenario(FaultKind::DuplicateRetry { count: 2 }).await;
    assert!(
        report.events_duplicate > 0,
        "retry should be deduplicated by event id: {report:?}"
    );
}

#[tokio::test]
async fn same_seed_is_byte_for_byte_reproducible_and_new_seed_changes_workload() {
    let first = Scenario::new(11)
        .with_events(500)
        .run()
        .await
        .expect("first run");
    let second = Scenario::new(11)
        .with_events(500)
        .run()
        .await
        .expect("second run");
    assert_eq!(first.trace_hash, second.trace_hash);
    assert_eq!(first, second);

    let other = Scenario::new(12)
        .with_events(500)
        .run()
        .await
        .expect("different seed run");
    assert_ne!(first.trace_hash, other.trace_hash);

    let other_again = Scenario::new(12)
        .with_events(500)
        .run()
        .await
        .expect("different seed run again");
    assert_eq!(other, other_again);
    assert_eq!(other.trace_hash, other_again.trace_hash);
}

/// A deliberately broken model. It acknowledges an event that is not in state
/// and records two writers accepting for the same shard in the same epoch.
struct BrokenModel {
    acks: Vec<AckRecord>,
    writers: Vec<WriterAccept>,
    present: BTreeSet<u64>,
    recoveries: Vec<aggbalancer_sim::RecoveryCheck>,
    replays: Vec<aggbalancer_sim::ReplayRecord>,
}

impl InvariantModel for BrokenModel {
    fn ack_records(&self) -> &[AckRecord] {
        &self.acks
    }

    fn contains_event(&self, event: u64) -> bool {
        self.present.contains(&event)
    }

    fn writer_accepts(&self) -> &[WriterAccept] {
        &self.writers
    }

    fn recovery_checks(&self) -> &[aggbalancer_sim::RecoveryCheck] {
        &self.recoveries
    }

    fn replay_records(&self) -> &[aggbalancer_sim::ReplayRecord] {
        &self.replays
    }
}

#[test]
fn checker_catches_missing_acknowledged_event_and_double_writer() {
    let broken = BrokenModel {
        acks: vec![AckRecord {
            event: 7,
            shard: 3,
            node: node("n0"),
            incarnation: Incarnation(1),
            batch: 1,
        }],
        writers: vec![
            WriterAccept {
                shard: 3,
                writer: WriterId::new("n0", Incarnation(1)),
                epoch: Epoch(1),
                seq: 0,
                events: 1,
            },
            WriterAccept {
                shard: 3,
                writer: WriterId::new("n1", Incarnation(1)),
                epoch: Epoch(1),
                seq: 1,
                events: 1,
            },
        ],
        present: BTreeSet::new(),
        recoveries: Vec::new(),
        replays: Vec::new(),
    };

    let report = InvariantChecker::default().check(&broken);
    assert!(!report.all_ok());

    let missing = report
        .failure_for(InvariantKind::AcknowledgedEventPresent)
        .expect("missing acknowledged event is caught");
    assert!(missing.detail.contains("missing"), "{missing:?}");
    assert!(missing.detail.contains('7'), "{missing:?}");

    let double = report
        .failure_for(InvariantKind::SingleWriterPerEpoch)
        .expect("double writer is caught");
    assert!(double.detail.contains("double-writer"), "{double:?}");
    assert!(double.detail.contains("shard 3"), "{double:?}");

    // The other two checks are genuinely run and pass for this construction.
    assert!(
        report
            .result_for(InvariantKind::RecoveryMatchesReplay)
            .expect("recovery checked")
            .ok
    );
    assert!(
        report
            .result_for(InvariantKind::ReplayWithinBudget)
            .expect("budget checked")
            .ok
    );
}

#[tokio::test]
async fn replay_budget_checker_reports_a_small_constructed_violation() {
    let model_config = ModelConfig {
        snapshot_every: 0,
        snapshot_interval_ms: 0,
        ..ModelConfig::default()
    };
    let mut model = ModelCluster::new(4, 64, model_config).expect("model builds");
    let tenant = TenantId("tenant".to_owned());
    let stream = StreamName("stream".to_owned());
    let shard = shard_for(&tenant, &stream, 64);
    let owner = model.owner_info(shard).expect("shard has an owner");

    let events = (0..5)
        .map(|index| aggbalancer_sim::WorkloadEvent::new(index + 1, index as i64 * 1_000, 1))
        .collect();
    let batch = ClientBatch::new(1, 1, tenant, stream, events, AckMode::Upload);
    let outcome = model
        .record_batch(&batch, owner.clone(), true, 0)
        .await
        .expect("batch accepted");
    assert_eq!(outcome.unique_events, 5);

    assert!(model.crash_node(&owner.node, 10));
    let dead = model
        .declare_dead(&owner.node, 20)
        .await
        .expect("death handled");
    assert!(dead.declared);
    assert!(!dead.moves.is_empty(), "shards must move to a new owner");

    // No snapshot was taken, so recovery had to replay all five events.
    let checker = InvariantChecker::new(ReplayBudget::new(2, u64::MAX));
    let report = checker.check(&model);
    let failure = report
        .failure_for(InvariantKind::ReplayWithinBudget)
        .expect("budget violation is reported");
    assert!(failure.detail.contains("violation"), "{failure:?}");
    assert!(failure.detail.contains("5 events"), "{failure:?}");

    // With a budget big enough, the same recovery passes.
    let generous = InvariantChecker::new(ReplayBudget::new(10, u64::MAX));
    assert!(generous.check(&model).all_ok());
}

#[test]
fn scenario_config_has_four_nodes_and_a_workload() {
    let config = ScenarioConfig::new(SEED);
    assert_eq!(config.node_count, 4);
    assert_eq!(config.workload.events, 10_000);
}
