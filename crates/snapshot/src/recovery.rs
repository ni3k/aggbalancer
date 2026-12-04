//! Bounded recovery from a manifest, a snapshot and the WAL tail.
//!
//! Recovery is read-only with respect to the manifest. It reads the current
//! manifest, loads and validates the snapshot it points at, optionally seals the
//! previous owner's WAL, then lists that owner's uploaded objects and replays
//! only the blocks for this shard whose sequence is after `covered_seq`.
//!
//! Applying records is caller-supplied because the WAL payload is opaque to
//! this crate. [`recover_into`] is the common case: it restores the snapshot
//! into an engine and invokes a closure for each replayed record.

use aggbalancer_core::{ObjectStore, ShardId};
use aggbalancer_plan::Engine;
use aggbalancer_wal::{BLOCK_PREFIX_LEN, OBJECT_TRAILER_LEN, Record, WalObjectReader};

use crate::container::Snapshot;
use crate::error::{BudgetKind, SnapshotError};
use crate::store::SnapshotStore;

/// Default maximum number of records replayed during one recovery.
pub const DEFAULT_MAX_REPLAYED_RECORDS: u64 = 1_000_000;

/// Default maximum number of WAL bytes read during one recovery (64 MiB).
pub const DEFAULT_MAX_REPLAYED_BYTES: u64 = 64 * 1024 * 1024;

/// Bounds and optional seal for one recovery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RecoveryConfig {
    /// Maximum records that may be replayed. `0` rejects any non-empty tail.
    pub max_replayed_records: u64,
    /// Maximum WAL object bytes that may be read. `0` rejects any tail read.
    pub max_replayed_bytes: u64,
    /// When set, seal the previous owner's WAL at this sequence before replay.
    ///
    /// The caller decides that the previous owner is dead and supplies the
    /// sequence a zombie uploader would use next. Recovery itself never claims
    /// the shard; issue #16 performs the claim and passes the seal decision in.
    pub seal_previous_owner_at: Option<u64>,
}

impl Default for RecoveryConfig {
    fn default() -> Self {
        Self {
            max_replayed_records: DEFAULT_MAX_REPLAYED_RECORDS,
            max_replayed_bytes: DEFAULT_MAX_REPLAYED_BYTES,
            seal_previous_owner_at: None,
        }
    }
}

impl RecoveryConfig {
    /// Create a config with explicit replay limits and no seal.
    pub const fn new(max_replayed_records: u64, max_replayed_bytes: u64) -> Self {
        Self {
            max_replayed_records,
            max_replayed_bytes,
            seal_previous_owner_at: None,
        }
    }

    /// Request a seal of the previous owner's WAL at `next_seq`.
    #[must_use]
    pub const fn with_seal(mut self, next_seq: u64) -> Self {
        self.seal_previous_owner_at = Some(next_seq);
        self
    }
}

/// What one recovery did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RecoveryReport {
    /// True when a snapshot was loaded and used as the replay starting point.
    pub snapshot_used: bool,
    /// `covered_seq` of the snapshot, if one was used.
    pub snapshot_covered_seq: Option<u64>,
    /// Number of WAL records selected for this shard after `covered_seq`.
    pub records_replayed: u64,
    /// WAL object bytes range-read (trailers, footers and matching blocks).
    pub bytes_read: u64,
    /// Result of sealing the previous owner's WAL, when requested.
    pub seal: Option<aggbalancer_manifest::SealOutcome>,
}

impl RecoveryReport {
    /// True when no snapshot existed and the WAL was replayed from the start.
    #[must_use]
    pub const fn replayed_from_start(&self) -> bool {
        !self.snapshot_used
    }
}

/// Data recovered from the manifest and WAL.
#[derive(Clone, Debug, Default)]
pub struct Recovery {
    report: RecoveryReport,
    snapshot: Option<Snapshot>,
    records: Vec<Record>,
}

impl Recovery {
    /// Report for this recovery.
    #[must_use]
    pub const fn report(&self) -> &RecoveryReport {
        &self.report
    }

    /// Snapshot that was loaded, if any.
    #[must_use]
    pub fn snapshot(&self) -> Option<&Snapshot> {
        self.snapshot.as_ref()
    }

    /// WAL records selected after `covered_seq`, sorted by sequence.
    #[must_use]
    pub fn records(&self) -> &[Record] {
        &self.records
    }

    /// Consume this recovery into its report, snapshot and records.
    #[must_use]
    pub fn into_parts(self) -> (RecoveryReport, Option<Snapshot>, Vec<Record>) {
        (self.report, self.snapshot, self.records)
    }

    /// Restore the snapshot into `engine`, if there is one.
    ///
    /// Returns `true` when a snapshot was restored. This does **not** apply the
    /// tail records; use [`Recovery::apply_to`] for that.
    pub fn restore_into(&self, engine: &mut Engine) -> Result<bool, SnapshotError> {
        match &self.snapshot {
            Some(snapshot) => {
                snapshot.restore_into(engine)?;
                Ok(true)
            }
            None => Ok(false),
        }
    }

    /// Restore the snapshot and apply every tail record in sequence order.
    pub fn apply_to<F>(&self, engine: &mut Engine, mut apply: F) -> Result<(), SnapshotError>
    where
        F: FnMut(&mut Engine, &Record) -> Result<(), SnapshotError>,
    {
        self.restore_into(engine)?;
        for record in &self.records {
            apply(engine, record)?;
        }
        Ok(())
    }
}

/// Recover a shard without applying the records to an engine.
///
/// See the module documentation for the exact order of operations. A shard with
/// no manifest has nothing to recover and yields an empty [`Recovery`].
pub async fn recover<S, M>(
    snapshots: &SnapshotStore<S>,
    manifests: &aggbalancer_manifest::ManifestStore<M>,
    shard: ShardId,
    config: &RecoveryConfig,
) -> Result<Recovery, SnapshotError>
where
    S: ObjectStore + Clone + 'static,
    M: ObjectStore,
{
    let Some(previous) = manifests.read_optional(shard).await? else {
        return Ok(Recovery::default());
    };

    let mut snapshot = None;
    let mut from_seq = 0u64;
    if let Some(pointer) = &previous.snapshot {
        let loaded = snapshots.read_pointer(shard, pointer).await?;
        from_seq = loaded.covered_seq().saturating_add(1);
        snapshot = Some(loaded);
    }

    let mut report = RecoveryReport {
        snapshot_used: snapshot.is_some(),
        snapshot_covered_seq: snapshot.as_ref().map(Snapshot::covered_seq),
        ..RecoveryReport::default()
    };

    if let Some(next_seq) = config.seal_previous_owner_at {
        report.seal = Some(
            manifests
                .seal_owner_wal(shard, &previous.owner, previous.incarnation, next_seq)
                .await?,
        );
    }

    let prefix = format!("wal/{}/{}/", previous.owner, previous.incarnation.0);
    let mut objects = snapshots.store().list(&prefix).await?;
    objects.retain(|meta| meta.key.starts_with(&prefix) && !meta.key.ends_with(".seal"));
    objects.sort_by(|left, right| left.key.cmp(&right.key));

    let mut records = Vec::new();
    let mut bytes_read = 0u64;
    for object in objects {
        let reader = WalObjectReader::open(snapshots.store(), object.key.clone()).await?;

        let object_bytes = shard_read_bytes(&reader, shard, from_seq);
        let next_bytes = bytes_read.saturating_add(object_bytes);
        if next_bytes > config.max_replayed_bytes {
            return Err(SnapshotError::BudgetExceeded {
                kind: BudgetKind::Bytes,
                limit: config.max_replayed_bytes,
                used: next_bytes,
            });
        }

        let mut shard_records = reader.read_shard(shard, from_seq).await?;
        let next_records = (records.len() as u64).saturating_add(shard_records.len() as u64);
        if next_records > config.max_replayed_records {
            return Err(SnapshotError::BudgetExceeded {
                kind: BudgetKind::Records,
                limit: config.max_replayed_records,
                used: next_records,
            });
        }

        bytes_read = next_bytes;
        records.append(&mut shard_records);
    }

    records.sort_by_key(|record| record.seq);
    report.records_replayed = records.len() as u64;
    report.bytes_read = bytes_read;

    Ok(Recovery {
        report,
        snapshot,
        records,
    })
}

/// Recover a shard into `engine`.
///
/// The snapshot (if any) is restored first, then `apply` is called for every
/// WAL record after `covered_seq`, in ascending sequence order. `apply` is
/// responsible for decoding the opaque record payload into an engine event.
pub async fn recover_into<S, M, F>(
    snapshots: &SnapshotStore<S>,
    manifests: &aggbalancer_manifest::ManifestStore<M>,
    shard: ShardId,
    engine: &mut Engine,
    config: &RecoveryConfig,
    apply: F,
) -> Result<RecoveryReport, SnapshotError>
where
    S: ObjectStore + Clone + 'static,
    M: ObjectStore,
    F: FnMut(&mut Engine, &Record) -> Result<(), SnapshotError>,
{
    let recovery = recover(snapshots, manifests, shard, config).await?;
    recovery.apply_to(engine, apply)?;
    Ok(recovery.report)
}

/// Bytes `read_shard` will fetch from one object: its trailer and footer plus
/// the matching blocks. This mirrors the access pattern in [`WalObjectReader`].
fn shard_read_bytes(reader: &WalObjectReader, shard: ShardId, from_seq: u64) -> u64 {
    let footer_region = reader
        .file_len()
        .saturating_sub(reader.footer_offset())
        .saturating_sub(OBJECT_TRAILER_LEN);
    let mut bytes = OBJECT_TRAILER_LEN.saturating_add(footer_region);
    for entry in reader.entries() {
        if entry.shard == shard && entry.seq_max >= from_seq {
            bytes = bytes.saturating_add(BLOCK_PREFIX_LEN + u64::from(entry.compressed_len));
        }
    }
    bytes
}
