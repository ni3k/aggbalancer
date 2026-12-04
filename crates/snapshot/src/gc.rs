//! Compaction and garbage collection (issue #11).
//!
//! The collector is deliberately conservative. It reads only WAL trailers and
//! footers (never block payloads), re-reads every manifest immediately before a
//! delete, and treats a missing or malformed manifest as "coverage unknown"
//! rather than as "not covered". Unknown coverage is reported and skipped.
//!
//! Three kinds of garbage are reclaimed:
//!
//! * covered WAL objects at `wal/<node>/<incarnation>/<seq>`;
//! * WAL objects and seal markers left behind by a fenced incarnation, once
//!   every block they contain is covered;
//! * snapshot blobs at `shards/<shard>/snap/<epoch>-<n>` that the live manifest
//!   does not reference.
//!
//! [`Gc::run`] performs one bounded, incremental pass. [`Gc::run_with_forcer`]
//! additionally invokes a [`SnapshotForcer`] for idle shards that are the sole
//! reason a WAL object cannot be deleted; the collector then re-checks coverage
//! and may delete the object in the same pass.
//!
//! # Safety rules
//!
//! * A WAL object is only deleted when every footer entry `(shard, seq_max)` is
//!   covered by a manifest snapshot with `covered_seq >= seq_max`.
//! * The live snapshot (the one named by the current manifest) is never
//!   deleted.
//! * Seal markers are only deleted for a complete, fenced incarnation whose
//!   data objects are all covered.
//! * Malformed WAL objects, malformed manifests and unparseable keys are counted
//!   in [`GcReport::skipped`] and recorded in [`GcReport::skips`]; they never
//!   panic.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};

use aggbalancer_core::{NodeId, ObjectMeta, ObjectStore, ShardId};
use aggbalancer_shard::{Manifest, ManifestStore, parse_manifest_key};
use aggbalancer_wal::{FooterEntry, WalObjectReader};

use crate::container::parse_blob_key;
use crate::error::SnapshotError;

/// Prefix of every uploaded WAL object.
pub const WAL_PREFIX: &str = "wal/";

/// Prefix of every shard manifest and snapshot blob.
pub const SHARDS_PREFIX: &str = "shards/";

/// Default number of WAL objects examined by one [`Gc::run`] pass.
pub const DEFAULT_MAX_OBJECTS: usize = 1024;

/// Bounds for one garbage-collection pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GcConfig {
    /// Maximum number of WAL objects (including seal markers) examined in one
    /// pass. `0` examines none.
    ///
    /// The list is sorted by key first, so successive runs make progress through
    /// the prefix without needing a cursor.
    pub max_objects: usize,
}

impl Default for GcConfig {
    fn default() -> Self {
        Self {
            max_objects: DEFAULT_MAX_OBJECTS,
        }
    }
}

impl GcConfig {
    /// Create a configuration with an explicit per-run object budget.
    #[must_use]
    pub const fn new(max_objects: usize) -> Self {
        Self { max_objects }
    }

    /// Set the per-run object budget.
    #[must_use]
    pub const fn with_max_objects(mut self, max_objects: usize) -> Self {
        self.max_objects = max_objects;
        self
    }
}

/// Why one object was skipped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GcSkipReason {
    /// A key under `wal/` does not have the documented shape.
    InvalidWalKey,
    /// The WAL object's trailer/footer could not be read or validated.
    MalformedWal(String),
    /// A shard manifest is missing, so coverage cannot be determined.
    MissingManifest {
        /// Shard whose manifest is missing.
        shard: ShardId,
    },
    /// A shard manifest exists but cannot be decoded.
    MalformedManifest {
        /// Shard whose manifest is malformed.
        shard: ShardId,
        /// Decoder error text.
        message: String,
    },
    /// The snapshot forcer failed. The WAL object was left in place.
    ForcerFailed(String),
    /// A seal marker could not be proven safe to delete.
    UnsafeSeal(String),
}

/// One skipped object and the reason it was not processed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GcSkip {
    /// Object key, or a synthetic key for a forcer failure.
    pub key: String,
    /// Why it was skipped.
    pub reason: GcSkipReason,
}

/// What one garbage-collection pass did.
///
/// `objects_deleted` counts every WAL object (data object or seal marker)
/// removed. `orphans_deleted` is the subset of those that belonged to a fenced
/// incarnation. Snapshot blobs are counted separately in
/// `snapshots_deleted`; their bytes are still included in `bytes_reclaimed`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct GcReport {
    /// WAL objects examined in this pass (including seal markers).
    pub objects_scanned: u64,
    /// WAL objects deleted in this pass.
    pub objects_deleted: u64,
    /// Bytes reclaimed from deleted WAL objects and snapshot blobs.
    pub bytes_reclaimed: u64,
    /// Snapshot blobs deleted in this pass.
    pub snapshots_deleted: u64,
    /// Deleted WAL objects that belonged to a fenced incarnation.
    pub orphans_deleted: u64,
    /// Objects (WAL or snapshot) whose coverage could not be determined.
    pub skipped: u64,
    /// Successful snapshots forced through [`SnapshotForcer`].
    pub forced_snapshots: u64,
    /// WAL objects that were examined but retained because coverage was not
    /// complete.
    pub retained: u64,
    /// Shards that were the sole blocker of at least one examined WAL object.
    pub force_needed: Vec<ShardId>,
    /// Details for each skipped object.
    pub skips: Vec<GcSkip>,
    /// True when more WAL objects exist beyond this pass's `max_objects` budget.
    pub budget_exhausted: bool,
}

impl GcReport {
    /// True when this pass found no work at all.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.objects_scanned == 0 && self.snapshots_deleted == 0 && self.forced_snapshots == 0
    }
}

/// Capture and commit a fresh snapshot for `shard`.
///
/// Issue #16 implements this on top of its live engine and
/// [`crate::commit_snapshot`]. The collector invokes it once per candidate shard
/// per pass and then re-checks coverage before deleting anything.
#[async_trait::async_trait]
pub trait SnapshotForcer: Send + Sync {
    /// Force a snapshot for `shard`.
    ///
    /// Returning `Ok(())` means a snapshot was written and committed (or the
    /// shard advanced enough that the collector's re-check will decide). An
    /// error is reported as a skip; the pass continues with other work.
    async fn force_snapshot(&mut self, shard: ShardId) -> Result<(), SnapshotError>;
}

#[derive(Clone, Debug)]
struct GcState {
    force_needed: BTreeSet<ShardId>,
}

impl Default for GcState {
    fn default() -> Self {
        Self {
            force_needed: BTreeSet::new(),
        }
    }
}

/// Incremental compaction and garbage collector over one object store.
#[derive(Clone, Debug)]
pub struct Gc<S> {
    store: S,
    config: GcConfig,
    state: Arc<Mutex<GcState>>,
}

impl<S> Gc<S> {
    /// Create a collector with the default budget.
    pub fn new(store: S) -> Self {
        Self::with_config(store, GcConfig::default())
    }

    /// Create a collector with an explicit budget.
    pub fn with_config(store: S, config: GcConfig) -> Self {
        Self {
            store,
            config,
            state: Arc::new(Mutex::new(GcState::default())),
        }
    }

    /// Borrow the underlying object store.
    pub const fn store(&self) -> &S {
        &self.store
    }

    /// Active configuration.
    pub const fn config(&self) -> &GcConfig {
        &self.config
    }

    /// Replace the configuration for future passes.
    pub fn set_config(&mut self, config: GcConfig) {
        self.config = config;
    }

    /// True when the last pass found `shard` to be the sole blocker of a WAL
    /// object that would otherwise be deletable.
    #[must_use]
    pub fn force_needed(&self, shard: ShardId) -> bool {
        self.state
            .lock()
            .map(|state| state.force_needed.contains(&shard))
            .unwrap_or(false)
    }

    /// Shards reported by the last pass, in ascending order.
    #[must_use]
    pub fn force_candidates(&self) -> Vec<ShardId> {
        self.state
            .lock()
            .map(|state| state.force_needed.iter().copied().collect())
            .unwrap_or_default()
    }

    fn set_force_needed(&self, shards: &BTreeSet<ShardId>) {
        if let Ok(mut state) = self.state.lock() {
            state.force_needed = shards.clone();
        }
    }
}

impl<S> Gc<S>
where
    S: ObjectStore + Clone + 'static,
{
    /// Run one bounded garbage-collection pass over `wal_prefix`.
    ///
    /// Snapshot blobs under `shards/` are cleaned in the same pass. Use
    /// [`Gc::run_all`] with the default [`WAL_PREFIX`].
    pub async fn run(&self, wal_prefix: &str) -> Result<GcReport, SnapshotError> {
        self.run_inner(wal_prefix, None).await
    }

    /// Run one pass over every WAL object (`wal/`).
    pub async fn run_all(&self) -> Result<GcReport, SnapshotError> {
        self.run(WAL_PREFIX).await
    }

    /// Run one pass and force snapshots for idle sole-blocker shards.
    ///
    /// The forcer is invoked at most once per shard per pass. After each
    /// invocation the collector re-reads manifests and retries deletion, so a
    /// snapshot committed by the forcer can unblock objects in the same pass.
    pub async fn run_with_forcer<F>(
        &self,
        wal_prefix: &str,
        forcer: &mut F,
    ) -> Result<GcReport, SnapshotError>
    where
        F: SnapshotForcer,
    {
        self.run_inner(wal_prefix, Some(forcer)).await
    }

    async fn run_inner(
        &self,
        wal_prefix: &str,
        forcer: Option<&mut dyn SnapshotForcer>,
    ) -> Result<GcReport, SnapshotError> {
        let mut report = GcReport::default();
        let prefix = if wal_prefix.is_empty() {
            WAL_PREFIX
        } else {
            wal_prefix
        };

        // Listing is the only operation whose failure aborts the pass. Every
        // per-object failure is reported and skipped.
        let mut listed = self.store.list(prefix).await?;
        listed.retain(|meta| meta.key.starts_with(prefix));
        listed.sort_by(|left, right| left.key.cmp(&right.key));

        // Group completeness matters for seal markers: a seal can only be
        // removed once every object of that incarnation in this prefix has been
        // seen in this pass.
        let mut total_by_group: BTreeMap<(NodeId, u64), usize> = BTreeMap::new();
        for meta in &listed {
            if let Some(key) = parse_wal_key(&meta.key) {
                *total_by_group
                    .entry((key.node, key.incarnation))
                    .or_default() += 1;
            }
        }

        let budget = self.config.max_objects;
        report.budget_exhausted = listed.len() > budget;
        let selected: Vec<ObjectMeta> = listed.into_iter().take(budget).collect();

        let mut work = Vec::with_capacity(selected.len());
        for meta in selected {
            report.objects_scanned = report.objects_scanned.saturating_add(1);
            let Some(key) = parse_wal_key(&meta.key) else {
                report.skipped = report.skipped.saturating_add(1);
                report.skips.push(GcSkip {
                    key: meta.key,
                    reason: GcSkipReason::InvalidWalKey,
                });
                continue;
            };

            if key.seal {
                work.push(ObjectWork {
                    meta,
                    node: key.node,
                    incarnation: key.incarnation,
                    is_seal: true,
                    entries: Vec::new(),
                    wal_error: None,
                });
                continue;
            }

            match WalObjectReader::open(&self.store, meta.key.clone()).await {
                Ok(reader) => work.push(ObjectWork {
                    meta,
                    node: key.node,
                    incarnation: key.incarnation,
                    is_seal: false,
                    entries: reader.entries().to_vec(),
                    wal_error: None,
                }),
                Err(error) => {
                    report.skipped = report.skipped.saturating_add(1);
                    report.skips.push(GcSkip {
                        key: meta.key.clone(),
                        reason: GcSkipReason::MalformedWal(error.to_string()),
                    });
                    work.push(ObjectWork {
                        meta,
                        node: key.node,
                        incarnation: key.incarnation,
                        is_seal: false,
                        entries: Vec::new(),
                        wal_error: Some(error.to_string()),
                    });
                }
            }
        }

        // Scan pass: find shards that are the *only* blocker of a WAL object.
        let mut force_candidates = BTreeSet::new();
        for object in &work {
            if object.is_seal || object.wal_error.is_some() || object.entries.is_empty() {
                continue;
            }
            let shards = entry_shards(&object.entries);
            let lookup = self.lookup_manifests(&shards).await;
            if let Coverage::Blocked(blockers) = coverage(&object.entries, &lookup)
                && blockers.len() == 1
            {
                force_candidates.extend(blockers);
            }
        }
        self.set_force_needed(&force_candidates);
        report.force_needed = force_candidates.iter().copied().collect();

        if let Some(force) = forcer {
            for shard in &force_candidates {
                match force.force_snapshot(*shard).await {
                    Ok(()) => {
                        report.forced_snapshots = report.forced_snapshots.saturating_add(1);
                    }
                    Err(error) => {
                        report.skipped = report.skipped.saturating_add(1);
                        report.skips.push(GcSkip {
                            key: format!("force:{shard}"),
                            reason: GcSkipReason::ForcerFailed(error.to_string()),
                        });
                    }
                }
            }
        }

        let selected_by_group = group_counts(&work);

        // Delete pass: re-read manifests for every decision. This is the race
        // guard between the scan and the delete.
        for object in &work {
            if object.is_seal {
                self.collect_seal_marker(
                    object,
                    &work,
                    &total_by_group,
                    &selected_by_group,
                    &mut report,
                )
                .await?;
                continue;
            }

            if let Some(error) = &object.wal_error {
                // Already recorded during the scan as MalformedWal.
                let _ = error;
                continue;
            }

            if object.entries.is_empty() {
                self.collect_empty_barrier(
                    object,
                    &work,
                    &total_by_group,
                    &selected_by_group,
                    &mut report,
                )
                .await?;
                continue;
            }

            let shards = entry_shards(&object.entries);
            let lookup = self.lookup_manifests(&shards).await;
            match coverage(&object.entries, &lookup) {
                Coverage::Covered => {
                    let orphan =
                        is_fenced(&object.entries, &lookup, &object.node, object.incarnation)
                            .unwrap_or(false);
                    self.delete_wal(object, orphan, &mut report).await?;
                }
                Coverage::Blocked(_) => {
                    report.retained = report.retained.saturating_add(1);
                }
                Coverage::Unknown => {
                    report.retained = report.retained.saturating_add(1);
                    self.report_unknown_coverage(object, &object.entries, &lookup, &mut report);
                }
            }
        }

        self.cleanup_snapshots(&mut report).await?;
        report.skips.sort_by(|left, right| left.key.cmp(&right.key));
        Ok(report)
    }

    async fn collect_seal_marker(
        &self,
        object: &ObjectWork,
        work: &[ObjectWork],
        total_by_group: &BTreeMap<(NodeId, u64), usize>,
        selected_by_group: &BTreeMap<(NodeId, u64), usize>,
        report: &mut GcReport,
    ) -> Result<(), SnapshotError> {
        let group = (object.node.clone(), object.incarnation);
        if total_by_group.get(&group) != selected_by_group.get(&group) {
            // Not all objects of this incarnation were examined; do not touch
            // the seal.
            return Ok(());
        }

        let members: Vec<&ObjectWork> = work
            .iter()
            .filter(|candidate| {
                candidate.node == object.node && candidate.incarnation == object.incarnation
            })
            .collect();

        match self
            .group_safety(&object.node, object.incarnation, &members)
            .await
        {
            GroupSafety::Safe => {
                self.delete_wal(object, true, report).await?;
            }
            GroupSafety::Unknown => {
                report.skipped = report.skipped.saturating_add(1);
                report.skips.push(GcSkip {
                    key: object.meta.key.clone(),
                    reason: GcSkipReason::UnsafeSeal(
                        "coverage of the fenced incarnation is unknown".to_owned(),
                    ),
                });
            }
            GroupSafety::Unsatisfied => {
                report.retained = report.retained.saturating_add(1);
            }
        }
        Ok(())
    }

    async fn collect_empty_barrier(
        &self,
        object: &ObjectWork,
        work: &[ObjectWork],
        total_by_group: &BTreeMap<(NodeId, u64), usize>,
        selected_by_group: &BTreeMap<(NodeId, u64), usize>,
        report: &mut GcReport,
    ) -> Result<(), SnapshotError> {
        let group = (object.node.clone(), object.incarnation);
        if total_by_group.get(&group) != selected_by_group.get(&group) {
            // An empty barrier carries no blocks, but removing it before the
            // entire fenced incarnation is known could reopen a sequence gap.
            report.retained = report.retained.saturating_add(1);
            return Ok(());
        }

        let members: Vec<&ObjectWork> = work
            .iter()
            .filter(|candidate| {
                candidate.node == object.node && candidate.incarnation == object.incarnation
            })
            .collect();

        match self
            .group_safety(&object.node, object.incarnation, &members)
            .await
        {
            GroupSafety::Safe => {
                self.delete_wal(object, true, report).await?;
            }
            GroupSafety::Unknown => {
                report.retained = report.retained.saturating_add(1);
                report.skipped = report.skipped.saturating_add(1);
                report.skips.push(GcSkip {
                    key: object.meta.key.clone(),
                    reason: GcSkipReason::UnsafeSeal(
                        "coverage of the fenced incarnation is unknown".to_owned(),
                    ),
                });
            }
            GroupSafety::Unsatisfied => {
                report.retained = report.retained.saturating_add(1);
            }
        }
        Ok(())
    }

    async fn delete_wal(
        &self,
        object: &ObjectWork,
        orphan: bool,
        report: &mut GcReport,
    ) -> Result<(), SnapshotError> {
        self.store.delete(&object.meta.key).await?;
        report.objects_deleted = report.objects_deleted.saturating_add(1);
        report.bytes_reclaimed = report.bytes_reclaimed.saturating_add(object.meta.size);
        if orphan {
            report.orphans_deleted = report.orphans_deleted.saturating_add(1);
        }
        Ok(())
    }

    async fn lookup_manifests(
        &self,
        shards: &BTreeSet<ShardId>,
    ) -> BTreeMap<ShardId, ManifestLookup> {
        let manifests = ManifestStore::new(self.store.clone());
        let mut out = BTreeMap::new();
        for &shard in shards {
            let lookup = match manifests.read_optional(shard).await {
                Ok(Some(manifest)) => ManifestLookup::Present(manifest),
                Ok(None) => ManifestLookup::Missing,
                Err(error) => ManifestLookup::Malformed(error.to_string()),
            };
            out.insert(shard, lookup);
        }
        out
    }

    async fn group_safety(
        &self,
        node: &NodeId,
        incarnation: u64,
        members: &[&ObjectWork],
    ) -> GroupSafety {
        if members.iter().any(|object| object.wal_error.is_some()) {
            return GroupSafety::Unknown;
        }

        let mut shards = BTreeSet::new();
        for object in members {
            if !object.is_seal {
                shards.extend(object.entries.iter().map(|entry| entry.shard));
            }
        }
        if shards.is_empty() {
            // No blocks means there is no evidence about which manifests this
            // incarnation belonged to; stay conservative.
            return GroupSafety::Unknown;
        }

        let lookup = self.lookup_manifests(&shards).await;
        for object in members {
            if object.is_seal {
                continue;
            }
            match coverage(&object.entries, &lookup) {
                Coverage::Covered => {}
                Coverage::Blocked(_) => return GroupSafety::Unsatisfied,
                Coverage::Unknown => return GroupSafety::Unknown,
            }
        }

        for shard in &shards {
            match lookup.get(shard) {
                Some(ManifestLookup::Present(manifest))
                    if manifest.owner != *node || manifest.incarnation.0 != incarnation =>
                {
                    // This shard is owned by a different incarnation, as a
                    // fenced incarnation must be.
                }
                _ => return GroupSafety::Unknown,
            }
        }

        GroupSafety::Safe
    }

    fn report_unknown_coverage(
        &self,
        object: &ObjectWork,
        entries: &[FooterEntry],
        lookup: &BTreeMap<ShardId, ManifestLookup>,
        report: &mut GcReport,
    ) {
        let mut seen = BTreeSet::new();
        for entry in entries {
            if !seen.insert(entry.shard) {
                continue;
            }
            match lookup.get(&entry.shard) {
                Some(ManifestLookup::Missing) => {
                    report.skipped = report.skipped.saturating_add(1);
                    report.skips.push(GcSkip {
                        key: object.meta.key.clone(),
                        reason: GcSkipReason::MissingManifest { shard: entry.shard },
                    });
                }
                Some(ManifestLookup::Malformed(message)) => {
                    report.skipped = report.skipped.saturating_add(1);
                    report.skips.push(GcSkip {
                        key: object.meta.key.clone(),
                        reason: GcSkipReason::MalformedManifest {
                            shard: entry.shard,
                            message: message.clone(),
                        },
                    });
                }
                Some(ManifestLookup::Present(_)) | None => {}
            }
        }
    }

    async fn cleanup_snapshots(&self, report: &mut GcReport) -> Result<(), SnapshotError> {
        let listed = self.store.list(SHARDS_PREFIX).await?;
        let mut blobs: BTreeMap<ShardId, Vec<ObjectMeta>> = BTreeMap::new();
        let mut shards = BTreeSet::new();

        for meta in listed {
            if let Some(shard) = parse_manifest_key(&meta.key) {
                shards.insert(shard);
            } else if let Some(blob) = parse_blob_key(&meta.key) {
                shards.insert(blob.shard);
                blobs.entry(blob.shard).or_default().push(meta);
            }
        }

        let manifests = ManifestStore::new(self.store.clone());
        for shard in shards {
            let Some(blob_list) = blobs.get(&shard) else {
                continue;
            };

            // A malformed manifest makes the live set unknowable. A genuinely
            // missing manifest has no live pointer, so every blob under it is
            // unreferenced garbage.
            let manifest = match manifests.read_optional(shard).await {
                Ok(manifest) => manifest,
                Err(error) => {
                    for blob in blob_list {
                        report.skipped = report.skipped.saturating_add(1);
                        report.skips.push(GcSkip {
                            key: blob.key.clone(),
                            reason: GcSkipReason::MalformedManifest {
                                shard,
                                message: error.to_string(),
                            },
                        });
                    }
                    continue;
                }
            };

            for blob in blob_list {
                // Re-read the manifest immediately before deleting the blob.
                let fresh = match manifests.read_optional(shard).await {
                    Ok(manifest) => manifest,
                    Err(error) => {
                        report.skipped = report.skipped.saturating_add(1);
                        report.skips.push(GcSkip {
                            key: blob.key.clone(),
                            reason: GcSkipReason::MalformedManifest {
                                shard,
                                message: error.to_string(),
                            },
                        });
                        continue;
                    }
                };

                if manifest
                    .as_ref()
                    .is_some_and(|manifest| live_snapshot_is(manifest, &blob.key))
                    || fresh
                        .as_ref()
                        .is_some_and(|manifest| live_snapshot_is(manifest, &blob.key))
                {
                    continue;
                }

                self.store.delete(&blob.key).await?;
                report.snapshots_deleted = report.snapshots_deleted.saturating_add(1);
                report.bytes_reclaimed = report.bytes_reclaimed.saturating_add(blob.size);
            }
        }

        Ok(())
    }
}

#[derive(Clone, Debug)]
struct ObjectWork {
    meta: ObjectMeta,
    node: NodeId,
    incarnation: u64,
    is_seal: bool,
    entries: Vec<FooterEntry>,
    wal_error: Option<String>,
}

#[derive(Clone, Debug)]
enum ManifestLookup {
    Present(Manifest),
    Missing,
    Malformed(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Coverage {
    Covered,
    Blocked(BTreeSet<ShardId>),
    Unknown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum GroupSafety {
    Safe,
    Unsatisfied,
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct WalKey {
    node: NodeId,
    incarnation: u64,
    seal: bool,
}

fn parse_wal_key(key: &str) -> Option<WalKey> {
    let rest = key.strip_prefix(WAL_PREFIX)?;
    let mut parts = rest.split('/');
    let node = parts.next()?;
    if node.is_empty() {
        return None;
    }
    let incarnation = parts.next()?.parse::<u64>().ok()?;
    let name = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    let suffix = name.strip_suffix(".seal");
    let (seq_text, seal) = match suffix {
        Some(text) => (text, true),
        None => (name, false),
    };
    if seq_text.is_empty() {
        return None;
    }
    let _seq = seq_text.parse::<u64>().ok()?;
    Some(WalKey {
        node: NodeId(node.to_owned()),
        incarnation,
        seal,
    })
}

fn entry_shards(entries: &[FooterEntry]) -> BTreeSet<ShardId> {
    entries.iter().map(|entry| entry.shard).collect()
}

fn coverage(entries: &[FooterEntry], lookup: &BTreeMap<ShardId, ManifestLookup>) -> Coverage {
    let mut blocked = BTreeSet::new();
    let mut unknown = false;

    for entry in entries {
        match lookup.get(&entry.shard) {
            Some(ManifestLookup::Present(manifest)) => {
                let covered = manifest
                    .snapshot
                    .as_ref()
                    .is_some_and(|pointer| pointer.covered_seq >= entry.seq_max);
                if !covered {
                    blocked.insert(entry.shard);
                }
            }
            Some(ManifestLookup::Missing | ManifestLookup::Malformed(_)) | None => {
                unknown = true;
            }
        }
    }

    if unknown {
        Coverage::Unknown
    } else if blocked.is_empty() {
        Coverage::Covered
    } else {
        Coverage::Blocked(blocked)
    }
}

fn is_fenced(
    entries: &[FooterEntry],
    lookup: &BTreeMap<ShardId, ManifestLookup>,
    node: &NodeId,
    incarnation: u64,
) -> Option<bool> {
    let mut fenced = true;
    for entry in entries {
        match lookup.get(&entry.shard) {
            Some(ManifestLookup::Present(manifest)) => {
                if manifest.owner == *node && manifest.incarnation.0 == incarnation {
                    fenced = false;
                }
            }
            _ => return None,
        }
    }
    Some(fenced)
}

fn live_snapshot_is(manifest: &Manifest, key: &str) -> bool {
    manifest
        .snapshot
        .as_ref()
        .is_some_and(|pointer| pointer.key == key)
}

fn group_counts(work: &[ObjectWork]) -> BTreeMap<(NodeId, u64), usize> {
    let mut counts = BTreeMap::new();
    for object in work {
        *counts
            .entry((object.node.clone(), object.incarnation))
            .or_default() += 1;
    }
    counts
}
