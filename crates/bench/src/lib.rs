//! Deterministic v0 benchmarks (issue #20).
//!
//! The harness runs three workloads against the real crates:
//!
//! 1. Placement: weighted rendezvous recompute for every shard.
//! 2. WAL append throughput: group commit with one fsync per batch.
//! 3. Recovery: snapshot load plus WAL tail replay over an in-memory store.
//!
//! Output is one line per measurement, with a stable `name=<section> key=value`
//! shape. It is deliberately machine-friendly; see `docs/benchmarks.md` for the
//! baselines and reproduction commands.
//!
//! Use [`BenchConfig::smoke`] for a tiny run that is suitable for CI. Use
//! [`BenchConfig::standard`] (the default) for the documented baseline sizes.

use std::{
    env, fmt, fs,
    hint::black_box,
    time::{Duration, Instant},
};

use aggbalancer_core::{
    AckMode, Incarnation, Member, MemberState, NodeId, ObjectStore, RingDocument,
};
use aggbalancer_objstore::MemoryStore;
use aggbalancer_placement::RendezvousPlacement;
use aggbalancer_plan::{
    AggregateSpec, CompiledPlan, Engine, Event, Expr, GroupKey, Plan, Row, Value,
};
use aggbalancer_snapshot::{
    ManifestStore, RecoveryConfig, Snapshot, SnapshotStore, commit_snapshot, recover_into,
};
use aggbalancer_wal::{LocalWal, Record, Uploader, UploaderConfig, WalConfig, encoded_len};
use tempfile::TempDir;
use thiserror::Error;

const RECOVERY_SHARD: u32 = 0;
const RECOVERY_NODE: &str = "n1";
const RECOVERY_INCARNATION: u64 = 1;
const RECOVERY_GROUPS: u64 = 256;
const RECOVERY_WINDOW_MS: i64 = 60_000;
const RECOVERY_BASE_MS: i64 = 1_700_000_000_000;
const RECOVERY_PAYLOAD_LEN: usize = 20;

/// A benchmark failure.
#[derive(Debug, Error)]
pub enum BenchError {
    /// Placement failed.
    #[error("placement: {0}")]
    Placement(#[from] aggbalancer_core::Error),
    /// The WAL failed.
    #[error("wal: {0}")]
    Wal(#[from] aggbalancer_wal::WalError),
    /// Snapshot storage or recovery failed.
    #[error("snapshot: {0}")]
    Snapshot(#[from] aggbalancer_snapshot::SnapshotError),
    /// A manifest operation failed.
    #[error("manifest: {0}")]
    Manifest(#[from] aggbalancer_snapshot::ManifestError),
    /// A plan operation failed.
    #[error("plan: {0}")]
    Plan(#[from] aggbalancer_plan::PlanError),
    /// The object store failed.
    #[error("object store: {0}")]
    Store(#[from] aggbalancer_core::StoreError),
    /// Temporary-file or directory I/O failed.
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
    /// The harness detected an inconsistent result.
    #[error("{0}")]
    Other(String),
}

/// Sizes for one harness run.
#[derive(Clone, Debug)]
pub struct BenchConfig {
    /// Shards in the placement workload.
    pub placement_shards: u32,
    /// Nodes in the placement workload.
    pub placement_nodes: usize,
    /// Timed placement recomputes.
    pub placement_iterations: usize,
    /// Records appended in the WAL workload.
    pub wal_records: usize,
    /// Records per group-commit batch.
    pub wal_batch: usize,
    /// Payload bytes per WAL record.
    pub wal_payload_bytes: usize,
    /// Total WAL log sizes for recovery cases.
    pub recovery_log_records: Vec<usize>,
}

impl BenchConfig {
    /// Tiny sizes for CI. This still exercises every section but finishes fast.
    #[must_use]
    pub fn smoke() -> Self {
        Self {
            placement_shards: 64,
            placement_nodes: 8,
            placement_iterations: 2,
            wal_records: 512,
            wal_batch: 32,
            wal_payload_bytes: 48,
            recovery_log_records: vec![512],
        }
    }

    /// The documented baseline sizes: 4096 shards x 100 nodes, 100k WAL
    /// records, and three recovery log sizes.
    #[must_use]
    pub fn standard() -> Self {
        Self {
            placement_shards: 4096,
            placement_nodes: 100,
            placement_iterations: 5,
            wal_records: 100_000,
            wal_batch: 256,
            wal_payload_bytes: 96,
            recovery_log_records: vec![10_000, 50_000, 100_000],
        }
    }
}

impl Default for BenchConfig {
    fn default() -> Self {
        Self::standard()
    }
}

/// One parseable benchmark line.
#[derive(Clone, Debug)]
pub struct Section {
    /// Stable section name (`placement`, `wal` or `recovery`).
    pub name: &'static str,
    fields: Vec<(&'static str, String)>,
}

impl Section {
    fn new(name: &'static str) -> Self {
        Self {
            name,
            fields: Vec::new(),
        }
    }

    fn field(mut self, key: &'static str, value: impl fmt::Display) -> Self {
        self.fields.push((key, value.to_string()));
        self
    }

    fn field_f64(self, key: &'static str, value: f64) -> Self {
        self.field(key, format!("{value:.3}"))
    }

    /// Renders this section as `bench name=<name> key=value ...`.
    #[must_use]
    pub fn render(&self) -> String {
        let mut line = format!("bench name={}", self.name);
        for (key, value) in &self.fields {
            line.push(' ');
            line.push_str(key);
            line.push('=');
            line.push_str(value);
        }
        line
    }
}

/// All benchmark sections from one run.
#[derive(Clone, Debug, Default)]
pub struct BenchReport {
    /// Sections in execution order. `recovery` may appear more than once.
    pub sections: Vec<Section>,
}

impl BenchReport {
    /// Renders the report, one line per section, with a trailing newline.
    #[must_use]
    pub fn render(&self) -> String {
        let mut out = String::new();
        for section in &self.sections {
            out.push_str(&section.render());
            out.push('\n');
        }
        out
    }

    /// True when a section with `name` is present.
    #[must_use]
    pub fn has_section(&self, name: &str) -> bool {
        self.sections.iter().any(|section| section.name == name)
    }
}

/// Runs the configured benchmarks.
pub async fn run(config: &BenchConfig) -> Result<BenchReport, BenchError> {
    let mut sections = Vec::with_capacity(2 + config.recovery_log_records.len());
    sections.push(bench_placement(config)?);
    sections.push(bench_wal(config)?);
    for &log_records in &config.recovery_log_records {
        sections.push(bench_recovery(log_records).await?);
    }
    Ok(BenchReport { sections })
}

fn bench_placement(config: &BenchConfig) -> Result<Section, BenchError> {
    let mut ring = RingDocument::new(config.placement_shards);
    ring.members = (0..config.placement_nodes)
        .map(|index| Member {
            id: NodeId(format!("n{index}")),
            address: String::new(),
            weight: 1.0,
            state: MemberState::Active,
            incarnation: Incarnation(1),
        })
        .collect();

    let placement = RendezvousPlacement::new();

    // Warm up so the timed loop measures the steady state, then verify the
    // shape once outside the timed region.
    let warm = placement.assign(&ring)?;
    if warm.len() != config.placement_shards as usize {
        return Err(BenchError::Other(format!(
            "placement returned {} owners for {} shards",
            warm.len(),
            config.placement_shards
        )));
    }

    let start = Instant::now();
    for _ in 0..config.placement_iterations {
        let assignment = placement.assign(&ring)?;
        black_box(assignment);
    }
    let elapsed = start.elapsed();

    let hashes = u128::from(config.placement_shards)
        * config.placement_nodes as u128
        * config.placement_iterations as u128;
    Ok(Section::new("placement")
        .field("iterations", config.placement_iterations)
        .field("shards", config.placement_shards)
        .field("nodes", config.placement_nodes)
        .field_f64("elapsed_ms", millis(elapsed))
        .field_f64(
            "recomputes_per_sec",
            rate(config.placement_iterations as u64, elapsed),
        )
        .field_f64(
            "assignments_per_sec",
            rate(
                config.placement_shards as u64 * config.placement_iterations as u64,
                elapsed,
            ),
        )
        .field_f64("hashes_per_sec", rate_u128(hashes, elapsed)))
}

fn bench_wal(config: &BenchConfig) -> Result<Section, BenchError> {
    if config.wal_batch == 0 {
        return Err(BenchError::Other("wal batch must be positive".to_owned()));
    }

    let batches = build_wal_batches(config);
    let mut bytes = 0u64;
    for batch in &batches {
        for record in batch {
            bytes = bytes.saturating_add(encoded_len(record)? as u64);
        }
    }

    let dir = bench_temp_dir()?;
    let mut wal = LocalWal::open(dir.path(), 1u64, WalConfig::default())?;

    let start = Instant::now();
    let mut fsyncs = 0u64;
    for batch in &batches {
        let outcome = wal.append(batch, AckMode::Fsync)?;
        if outcome.fsynced {
            fsyncs += 1;
        }
    }
    let elapsed = start.elapsed();

    let committed = wal.committed_seq().map_or(0, |seq| seq + 1);
    if committed != config.wal_records as u64 {
        return Err(BenchError::Other(format!(
            "wal committed {committed} records, expected {}",
            config.wal_records
        )));
    }

    Ok(Section::new("wal")
        .field("iterations", batches.len())
        .field("records", config.wal_records)
        .field("batch_records", config.wal_batch)
        .field("fsyncs", fsyncs)
        .field("bytes", bytes)
        .field_f64("elapsed_ms", millis(elapsed))
        .field_f64("records_per_sec", rate(config.wal_records as u64, elapsed))
        .field_f64("mb_per_sec", rate(bytes, elapsed) / 1_000_000.0)
        .field_f64("batches_per_sec", rate(batches.len() as u64, elapsed)))
}

async fn bench_recovery(log_records: usize) -> Result<Section, BenchError> {
    if log_records < 2 {
        return Err(BenchError::Other(
            "recovery log size must be at least 2 records".to_owned(),
        ));
    }

    let plan = recovery_plan()?;
    let covered = log_records / 10;
    let store = MemoryStore::new();
    let manifests = ManifestStore::new(store.clone());
    let claimed = manifests
        .claim(RECOVERY_SHARD, RECOVERY_NODE, RECOVERY_INCARNATION)
        .await?;

    let mut snapshot_engine = Engine::new(plan.clone());
    for index in 0..covered as u64 {
        push_recovery_event(&mut snapshot_engine, index)?;
    }
    let snapshot = Snapshot::capture(
        RECOVERY_SHARD,
        claimed.epoch,
        covered as u64,
        snapshot_engine.watermark().unwrap_or_default(),
        &snapshot_engine,
    );
    let snapshot_bytes = snapshot.encode()?.len() as u64;

    let snapshots = SnapshotStore::new(store.clone());
    let pointer = snapshots.publish(&snapshot, 0, 0).await?;
    commit_snapshot(
        &manifests,
        RECOVERY_SHARD,
        RECOVERY_NODE,
        RECOVERY_INCARNATION,
        claimed.epoch,
        pointer,
    )
    .await?;

    let tail: Vec<Record> = (covered..log_records)
        .map(|index| Record {
            shard: RECOVERY_SHARD,
            seq: index as u64 + 1,
            event_time_ms: recovery_time(index as u64),
            event_id: None,
            payload: recovery_payload(index as u64),
        })
        .collect();

    let mut uploader = Uploader::new(
        &store,
        RECOVERY_NODE,
        RECOVERY_INCARNATION,
        UploaderConfig::new()
            .with_target_block_bytes(64 * 1024)
            .with_max_object_bytes(4 * 1024 * 1024),
    );
    for chunk in tail.chunks(1_024) {
        uploader.submit(chunk, AckMode::Fsync).await?;
        uploader.flush().await?;
    }

    let mut log_bytes = 0u64;
    for object in store.list("wal/").await? {
        log_bytes = log_bytes.saturating_add(object.size);
    }

    let mut recovered = Engine::new(plan.clone());
    let start = Instant::now();
    let report = recover_into(
        &SnapshotStore::new(store.clone()),
        &ManifestStore::new(store.clone()),
        RECOVERY_SHARD,
        &mut recovered,
        &RecoveryConfig::default(),
        apply_recovery_record,
    )
    .await?;
    let elapsed = start.elapsed();

    let expected_tail = (log_records - covered) as u64;
    if report.records_replayed != expected_tail {
        return Err(BenchError::Other(format!(
            "recovery replayed {} records, expected {expected_tail}",
            report.records_replayed
        )));
    }
    if !report.snapshot_used {
        return Err(BenchError::Other(
            "recovery did not use the committed snapshot".to_owned(),
        ));
    }

    // Correctness check outside the timed region: the recovered state must equal
    // a clean replay of every event.
    let mut expected = Engine::new(plan);
    for index in 0..log_records as u64 {
        push_recovery_event(&mut expected, index)?;
    }
    if recovered.snapshot_state() != expected.snapshot_state() {
        return Err(BenchError::Other(format!(
            "recovered state differs from clean replay at {log_records} records"
        )));
    }

    Ok(Section::new("recovery")
        .field("iterations", 1)
        .field("log_records", log_records)
        .field("snapshot_records", covered)
        .field("replayed_records", report.records_replayed)
        .field("snapshot_used", report.snapshot_used)
        .field("snapshot_bytes", snapshot_bytes)
        .field("log_bytes", log_bytes)
        .field_f64("elapsed_ms", millis(elapsed))
        .field_f64("records_per_sec", rate(report.records_replayed, elapsed))
        .field_f64("mb_per_sec", rate(log_bytes, elapsed) / 1_000_000.0))
}

fn recovery_plan() -> Result<CompiledPlan, BenchError> {
    let plan = Plan::builder("events")
        .tumbling(RECOVERY_WINDOW_MS)
        .aggregate(
            vec![GroupKey::new("bucket", Expr::column("bucket"))],
            vec![
                AggregateSpec::count_all("events"),
                AggregateSpec::sum("value", Expr::column("value")),
            ],
        )
        .sink("bench_recovery")
        .compile()?;
    Ok(plan)
}

fn push_recovery_event(engine: &mut Engine, index: u64) -> Result<(), BenchError> {
    let mut row = Row::new();
    row.insert("bucket".to_owned(), Value::Int(recovery_bucket(index)));
    row.insert("value".to_owned(), Value::Int(recovery_value(index)));
    engine.push(Event::new(recovery_time(index), row))?;
    Ok(())
}

fn apply_recovery_record(
    engine: &mut Engine,
    record: &Record,
) -> Result<(), aggbalancer_snapshot::SnapshotError> {
    let bytes = record.payload.as_slice();
    if bytes.len() != RECOVERY_PAYLOAD_LEN {
        return Err(aggbalancer_snapshot::SnapshotError::Replay(format!(
            "record {} has {} payload bytes, expected {RECOVERY_PAYLOAD_LEN}",
            record.seq,
            bytes.len()
        )));
    }

    let time = i64::from_le_bytes(bytes[0..8].try_into().expect("fixed slice"));
    let bucket = u32::from_le_bytes(bytes[8..12].try_into().expect("fixed slice"));
    let value = i64::from_le_bytes(bytes[12..20].try_into().expect("fixed slice"));

    let mut row = Row::new();
    row.insert("bucket".to_owned(), Value::Int(i64::from(bucket)));
    row.insert("value".to_owned(), Value::Int(value));
    engine
        .push(Event::new(time, row))
        .map_err(|error| aggbalancer_snapshot::SnapshotError::Replay(error.to_string()))?;
    Ok(())
}

fn recovery_time(index: u64) -> i64 {
    RECOVERY_BASE_MS + (index % RECOVERY_WINDOW_MS as u64) as i64
}

fn recovery_bucket(index: u64) -> i64 {
    (index % RECOVERY_GROUPS) as i64
}

fn recovery_value(index: u64) -> i64 {
    (index % 7) as i64
}

fn recovery_payload(index: u64) -> Vec<u8> {
    let mut out = Vec::with_capacity(RECOVERY_PAYLOAD_LEN);
    out.extend_from_slice(&recovery_time(index).to_le_bytes());
    out.extend_from_slice(&(recovery_bucket(index) as u32).to_le_bytes());
    out.extend_from_slice(&recovery_value(index).to_le_bytes());
    debug_assert_eq!(out.len(), RECOVERY_PAYLOAD_LEN);
    out
}

fn build_wal_batches(config: &BenchConfig) -> Vec<Vec<Record>> {
    let mut batches = Vec::with_capacity(config.wal_records.div_ceil(config.wal_batch));
    let mut record_index = 0usize;
    while record_index < config.wal_records {
        let batch_len = config.wal_batch.min(config.wal_records - record_index);
        let mut batch = Vec::with_capacity(batch_len);
        for _ in 0..batch_len {
            let payload = deterministic_payload(record_index as u64, config.wal_payload_bytes);
            batch.push(Record::new(
                (record_index % 64) as u32,
                1_700_000_000_000 + record_index as i64,
                payload,
            ));
            record_index += 1;
        }
        batches.push(batch);
    }
    batches
}

fn deterministic_payload(index: u64, len: usize) -> Vec<u8> {
    let mut state = index
        .wrapping_mul(0x9E37_79B9_7F4A_7C15)
        .wrapping_add(0xD1B5_4A32_D192_ED03);
    let mut payload = vec![0u8; len];
    for byte in &mut payload {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        *byte = (state >> 33) as u8;
    }
    payload
}

fn bench_temp_dir() -> Result<TempDir, BenchError> {
    match env::var_os("AGG_BENCH_TMPDIR") {
        Some(path) => {
            fs::create_dir_all(&path)?;
            Ok(TempDir::new_in(path)?)
        }
        None => Ok(TempDir::new()?),
    }
}

fn millis(elapsed: Duration) -> f64 {
    elapsed.as_secs_f64() * 1_000.0
}

fn rate(count: u64, elapsed: Duration) -> f64 {
    rate_f64(count as f64, elapsed)
}

fn rate_u128(count: u128, elapsed: Duration) -> f64 {
    rate_f64(count as f64, elapsed)
}

fn rate_f64(count: f64, elapsed: Duration) -> f64 {
    let seconds = elapsed.as_secs_f64().max(1e-12);
    count / seconds
}
