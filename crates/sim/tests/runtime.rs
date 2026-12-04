//! Simulation tests driven by real `ShardManager` instances.
//!
//! Run with:
//!
//! ```sh
//! CARGO_TARGET_DIR=/root/.cache/aggbalancer/target-sim2 cargo test -p aggbalancer-sim
//! ```

use aggbalancer_core::{AckMode, NodeId, ShardId, StreamName, TenantId, shard_for};
use aggbalancer_ingest::IngestEvent;
use aggbalancer_objstore::Operation;
use aggbalancer_sim::{
    ClientBatch, ClusterModel, FaultKind, InvariantChecker, InvariantKind, ModelConfig,
    ReplayBudget, RuntimeCluster, RuntimeConfig, Scenario, ScheduledFault, Sim, SimConfig,
    SimEvent, WorkloadEvent,
};

const SEED: u64 = 0x5EED_0020;

fn node(name: &str) -> NodeId {
    NodeId(name.to_owned())
}

#[tokio::test]
async fn four_node_no_fault_run_uses_real_shards() {
    let report = Scenario::runtime(SEED)
        .with_events(600)
        .run()
        .await
        .expect("runtime scenario runs");

    assert_eq!(report.steps, 600);
    assert_eq!(report.events_acked, 600);
    assert_eq!(report.events_accepted, 600);
    assert_eq!(report.events_duplicate, 0);
    assert_eq!(report.events_dropped, 0);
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

#[tokio::test]
async fn crash_takeover_recovers_real_shards() {
    let report = Scenario::runtime(SEED)
        .with_events(600)
        .with_fault_at(
            1_000,
            FaultKind::NodeCrash {
                node: node("n1"),
                dead_after_ms: 100,
            },
        )
        .run()
        .await
        .expect("crash scenario runs");

    assert!(report.events_accepted > 0);
    assert!(report.shards_recovered > 0, "{report:?}");
    assert!(report.handovers > 0, "{report:?}");
    assert!(
        report.replay_records > 0,
        "the recovered shards should have a WAL tail: {report:?}"
    );
    assert_eq!(
        report.events_accepted, report.events_acked,
        "every accepted upload-ack event must be acknowledged"
    );
    assert!(
        report.all_invariants_hold(),
        "invariant failure: {:?}",
        report.invariant_report
    );
}

#[tokio::test]
async fn zombie_former_owner_is_fenced_by_the_manifest() {
    let report = Scenario::runtime(SEED)
        .with_events(600)
        .with_fault_at(
            1_000,
            FaultKind::ZombieNode {
                node: node("n1"),
                dead_after_ms: 100,
                wake_after_ms: 500,
            },
        )
        .run()
        .await
        .expect("zombie scenario runs");

    assert!(report.events_accepted > 0);
    assert!(
        report.fenced_writes > 0,
        "the stale write path must reject the zombie: {report:?}"
    );
    assert!(
        report.fenced_appends > 0,
        "the real manifest fence must reject the zombie append: {report:?}"
    );
    assert!(
        report.all_invariants_hold(),
        "invariant failure: {:?}",
        report.invariant_report
    );
}

async fn outage_report(fsync_every: Option<u64>) -> aggbalancer_sim::SimReport {
    let mut scenario = Scenario::runtime(SEED)
        .with_events(600)
        .with_fault_at(1_000, FaultKind::StoreOutage { duration_ms: 400 });
    if let Some(every) = fsync_every {
        scenario = scenario.with_fsync_every(every);
    }
    scenario
        .with_model(ModelConfig {
            // Keep windows open during the short run so an fsync append does
            // not also need to write a closed result object.
            window_ms: 10_000_000,
            ..ModelConfig::default()
        })
        .run()
        .await
        .expect("outage scenario runs")
}

#[tokio::test]
async fn store_outage_upload_ack_rejects_but_fsync_ack_preserves() {
    let upload = outage_report(None).await;
    assert!(upload.store_failures > 0, "{upload:?}");
    assert!(
        upload.events_dropped > 0,
        "upload-ack batches during the outage must be rejected: {upload:?}"
    );
    assert!(
        upload.events_acked < 600,
        "not every upload-ack batch can succeed during a write outage: {upload:?}"
    );
    assert!(
        upload.all_invariants_hold(),
        "{:?}",
        upload.invariant_report
    );

    let fsync = outage_report(Some(1)).await;
    assert!(fsync.store_failures > 0, "{fsync:?}");
    assert_eq!(
        fsync.events_acked, 600,
        "fsync-ack batches must stay acknowledged and be uploaded after the outage: {fsync:?}"
    );
    assert_eq!(fsync.events_accepted, 600, "{fsync:?}");
    assert_eq!(fsync.events_dropped, 0, "{fsync:?}");
    assert!(fsync.all_invariants_hold(), "{:?}", fsync.invariant_report);
}

#[tokio::test]
async fn upload_ack_retry_after_outage_is_accepted_once() {
    let sim_config = SimConfig {
        shard_count: 8,
        model: ModelConfig {
            window_ms: 10_000_000,
            ..ModelConfig::default()
        },
        ..SimConfig::default()
    };
    let model = RuntimeCluster::from_sim_config(&sim_config)
        .await
        .expect("runtime cluster");
    let mut sim = Sim::with_model(SEED, sim_config, model).await.expect("sim");

    let (tenant, stream) = tenant_stream_for_shard(0, 8);
    let batch = batch_for(1, &tenant, &stream, &[(1, 0), (2, 1_000)]);
    sim.schedule_fault(ScheduledFault::new(
        10,
        FaultKind::StoreOutage { duration_ms: 100 },
    ));
    // First delivery fails its upload and is not acknowledged.
    sim.schedule_at(20, SimEvent::Batch(batch.clone()));
    // The client retries the same event ids after the outage. The runtime's
    // manager has been rebuilt and the batch is appended exactly once.
    sim.schedule_at(200, SimEvent::Batch(batch));

    sim.run_until_idle(100).await.expect("run");
    let report = sim.report();
    assert!(report.store_failures > 0, "{report:?}");
    assert!(
        report.events_dropped > 0,
        "first attempt must fail: {report:?}"
    );
    assert_eq!(report.events_accepted, 2);
    assert_eq!(report.events_acked, 2);
    assert_eq!(report.events_duplicate, 0);
    assert!(
        report.all_invariants_hold(),
        "{:?}",
        report.invariant_report
    );
}

#[tokio::test]
async fn duplicate_retry_is_deduplicated_by_event_id() {
    let report = Scenario::runtime(SEED)
        .with_events(600)
        .with_fault_at(1_000, FaultKind::DuplicateRetry { count: 2 })
        .run()
        .await
        .expect("duplicate retry scenario runs");

    assert!(
        report.events_duplicate > 0,
        "retries must be deduplicated: {report:?}"
    );
    assert_eq!(report.events_acked, 600);
    assert_eq!(report.events_accepted, 600);
    assert!(
        report.all_invariants_hold(),
        "{:?}",
        report.invariant_report
    );
}

#[tokio::test]
async fn lost_response_recovers_the_committed_write() {
    let report = Scenario::runtime(SEED)
        .with_events(600)
        .with_fault_at(
            1_000,
            FaultKind::LostResponse {
                operation: Operation::Put,
                count: 1,
            },
        )
        .with_model(ModelConfig {
            window_ms: 1_000,
            ..ModelConfig::default()
        })
        .run()
        .await
        .expect("lost response scenario runs");

    assert!(
        report.lost_responses > 0,
        "the fault must actually lose a response: {report:?}"
    );
    assert_eq!(
        report.events_acked, 600,
        "the committed but unacknowledged batch must be recovered and acked: {report:?}"
    );
    assert_eq!(report.events_accepted, 600);
    assert!(
        report.all_invariants_hold(),
        "{:?}",
        report.invariant_report
    );
}

#[tokio::test]
async fn same_seed_is_reproducible_with_the_real_runtime() {
    let run = || async {
        Scenario::runtime(21)
            .with_events(300)
            .with_fault_at(
                500,
                FaultKind::NodeCrash {
                    node: node("n2"),
                    dead_after_ms: 50,
                },
            )
            .run()
            .await
            .expect("runtime run")
    };

    let first = run().await;
    let second = run().await;
    assert_eq!(first, second);
    assert_eq!(first.trace_hash, second.trace_hash);

    let other = Scenario::runtime(22)
        .with_events(300)
        .run()
        .await
        .expect("different seed run");
    assert_ne!(first.trace_hash, other.trace_hash);
}

fn tenant_stream_for_shard(shard: ShardId, shard_count: u32) -> (TenantId, StreamName) {
    for tenant in 0..10_000u32 {
        let tenant = TenantId(format!("t{tenant}"));
        let stream = StreamName("s0".to_owned());
        if shard_for(&tenant, &stream, shard_count) == shard {
            return (tenant, stream);
        }
    }
    panic!("no tenant maps to shard {shard}");
}

fn batch_for(
    id: u64,
    tenant: &TenantId,
    stream: &StreamName,
    events: &[(u64, i64)],
) -> ClientBatch {
    ClientBatch::new(
        id,
        1,
        tenant.clone(),
        stream.clone(),
        events
            .iter()
            .map(|(id, time)| WorkloadEvent::new(*id, *time, 7))
            .collect(),
        AckMode::Upload,
    )
}

#[tokio::test]
async fn runtime_invariants_fail_on_deliberately_corrupted_shard_state() {
    let config = RuntimeConfig {
        node_count: 4,
        shard_count: 8,
        model: ModelConfig {
            window_ms: 10_000_000,
            ..ModelConfig::default()
        },
        replay_budget: ReplayBudget::default(),
        store_seed: 3,
        base_wall_ms: 1_700_000_000_000,
    };
    let mut cluster = RuntimeCluster::new(config).await.expect("runtime cluster");
    let (tenant, stream) = tenant_stream_for_shard(0, 8);
    let shard = shard_for(&tenant, &stream, 8);
    let owner = cluster.owner_info(shard).expect("shard has an owner");
    let batch = batch_for(1, &tenant, &stream, &[(1, 0), (2, 1_000)]);
    let outcome = cluster
        .record_batch(&batch, owner.clone(), true, 0)
        .await
        .expect("batch accepted");
    assert_eq!(outcome.unique_events, 2);

    let checker = InvariantChecker::default();
    assert!(
        checker.check(&cluster).all_ok(),
        "healthy runtime must pass before corruption"
    );

    // Corrupt the *real* engine behind the simulator's ledger.
    let extra = IngestEvent::new(
        2_000,
        Some("extra".to_owned()),
        br#"{"id":"extra","tenant":"t0","stream":"s0","value":9,"ts":2000}"#.to_vec(),
    );
    cluster
        .manager(&owner.node)
        .expect("owner manager")
        .append(
            &tenant,
            &stream,
            shard,
            std::slice::from_ref(&extra),
            AckMode::Upload,
        )
        .await
        .expect("corrupting append");
    cluster.refresh_observations().await;

    let report = checker.check(&cluster);
    let failure = report
        .failure_for(InvariantKind::AcknowledgedEventPresent)
        .expect("acknowledged events must be checked against the real engine");
    assert!(failure.detail.contains("missing"), "{failure:?}");
}

#[tokio::test]
async fn runtime_recovery_and_budget_invariants_are_not_vacuous() {
    let config = RuntimeConfig {
        node_count: 4,
        shard_count: 8,
        model: ModelConfig {
            snapshot_every: 0,
            snapshot_interval_ms: 0,
            window_ms: 10_000_000,
            ..ModelConfig::default()
        },
        replay_budget: ReplayBudget::default(),
        store_seed: 4,
        base_wall_ms: 1_700_000_000_000,
    };
    let mut cluster = RuntimeCluster::new(config).await.expect("runtime cluster");
    let (tenant, stream) = tenant_stream_for_shard(0, 8);
    let shard = shard_for(&tenant, &stream, 8);
    let owner = cluster.owner_info(shard).expect("owner");
    let events: Vec<(u64, i64)> = (0..5)
        .map(|index| (index + 1, index as i64 * 1_000))
        .collect();
    let batch = batch_for(1, &tenant, &stream, &events);
    cluster
        .record_batch(&batch, owner.clone(), true, 0)
        .await
        .expect("batch accepted");

    assert!(cluster.crash_node(&owner.node, 10));
    let dead = cluster
        .declare_dead(&owner.node, 20)
        .await
        .expect("death handled");
    assert!(dead.declared);
    assert!(!dead.moves.is_empty());

    // The runtime recovery matches a clean replay.
    let healthy = InvariantChecker::new(ReplayBudget::new(10, u64::MAX));
    let report = healthy.check(&cluster);
    assert!(
        report
            .result_for(InvariantKind::RecoveryMatchesReplay)
            .expect("recovery checked")
            .ok,
        "{report:?}"
    );
    assert!(
        report
            .result_for(InvariantKind::ReplayWithinBudget)
            .expect("budget checked")
            .ok,
        "{report:?}"
    );

    // A tiny budget must fail against the real recovery report.
    let tight = InvariantChecker::new(ReplayBudget::new(2, u64::MAX));
    let report = tight.check(&cluster);
    let failure = report
        .failure_for(InvariantKind::ReplayWithinBudget)
        .expect("the real replay must exceed a 2-record budget");
    assert!(failure.detail.contains("replayed"), "{failure:?}");

    // Corrupt the recovered engine and re-record the comparison: invariant #3
    // must notice a recovered state that differs from a clean replay.
    let new_owner = cluster.owner_info(shard).expect("new owner");
    let extra = IngestEvent::new(
        9_000,
        Some("extra-recovery".to_owned()),
        br#"{"id":"extra-recovery","tenant":"t0","stream":"s0","value":11,"ts":9000}"#.to_vec(),
    );
    cluster
        .manager(&new_owner.node)
        .expect("new owner manager")
        .append(
            &tenant,
            &stream,
            shard,
            std::slice::from_ref(&extra),
            AckMode::Upload,
        )
        .await
        .expect("corrupting append");
    cluster
        .recheck_recovery(shard, aggbalancer_core::Epoch(2))
        .await
        .expect("recovery recheck");
    let report = healthy.check(&cluster);
    assert!(
        report
            .failure_for(InvariantKind::RecoveryMatchesReplay)
            .is_some(),
        "a corrupted recovered engine must fail invariant #3: {report:?}"
    );
}

#[tokio::test]
async fn controller_crash_keeps_the_ring_stable() {
    let report = Scenario::runtime(SEED)
        .with_events(300)
        .with_fault_at(
            500,
            FaultKind::ControllerCrash {
                takeover_after_ms: 100,
            },
        )
        .run()
        .await
        .expect("controller crash scenario runs");

    assert!(report.faults_applied > 0);
    assert_eq!(
        report.handovers, 0,
        "a controller crash must not move shards: {report:?}"
    );
    assert!(
        report.all_invariants_hold(),
        "{:?}",
        report.invariant_report
    );
}
