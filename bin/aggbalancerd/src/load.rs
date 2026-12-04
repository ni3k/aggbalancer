//! Per-node load reporting.
//!
//! Every node reports its shard load to `nodes/<node>/load` roughly every ten
//! seconds. The report is computed from [`ShardManager`]'s monotonic append
//! counters, so it is a rate over the interval since the previous report. The
//! first interval has no baseline and therefore publishes zero rates; it only
//! establishes the baseline and the current state sizes.

use std::collections::BTreeMap;

use aggbalancer_balancer::{LoadReport, LoadStore, ShardLoad};
use aggbalancer_core::{Incarnation, NodeId, ShardId};
use aggbalancer_shard::{ShardLoadSample, ShardManager};

use crate::error::DaemonError;
use crate::store::SharedStore;

/// Architecture section 9 cadence for load reports.
pub const LOAD_REPORT_INTERVAL_MS: u64 = 10_000;

/// Build a load report from two snapshots.
///
/// `elapsed_ms` is the monotonic time since the previous report. A missing
/// previous snapshot reports zero rates for every shard (the first interval),
/// which avoids interpreting lifetime totals as a one-interval spike. A shard
/// that appears for the first time in a later report also reports zero for
/// that interval, then a normal delta from the next report onward.
#[must_use]
pub fn build_load_report(
    node: &NodeId,
    incarnation: Incarnation,
    snapshot: &BTreeMap<ShardId, ShardLoadSample>,
    previous: Option<&BTreeMap<ShardId, ShardLoadSample>>,
    elapsed_ms: u64,
) -> LoadReport {
    let window_ms = elapsed_ms.max(1);
    let elapsed_seconds = if elapsed_ms == 0 {
        0.0
    } else {
        elapsed_ms as f64 / 1_000.0
    };

    let mut shards = BTreeMap::new();
    for (shard, sample) in snapshot {
        let delta = match previous {
            None => Default::default(),
            Some(previous) => sample.delta_since(previous.get(shard)),
        };
        let (events_per_s, bytes_per_s) = if elapsed_seconds > 0.0 {
            (
                delta.events as f64 / elapsed_seconds,
                delta.bytes as f64 / elapsed_seconds,
            )
        } else {
            (0.0, 0.0)
        };
        shards.insert(
            *shard,
            ShardLoad {
                events_per_s,
                bytes_per_s,
                // The shard manager does not yet account for CPU time or WAL
                // upload lag per shard. They stay zero until those sources are
                // wired in, never negative or NaN.
                cpu_s_per_s: 0.0,
                state_bytes: sample.state_bytes,
                upload_lag_ms: 0,
            },
        );
    }

    LoadReport {
        node: node.clone(),
        incarnation,
        window_ms,
        shards,
    }
}

/// Stateful reporter: remembers the previous snapshot and monotonic time and
/// writes each report through the EWMA-smoothed load store.
pub struct LoadReporter {
    node: NodeId,
    incarnation: Incarnation,
    store: LoadStore,
    interval_ms: u64,
    last_at_ms: Option<u64>,
    last_snapshot: Option<BTreeMap<ShardId, ShardLoadSample>>,
}

impl LoadReporter {
    /// Create a reporter for one node incarnation.
    #[must_use]
    pub fn new(node: NodeId, incarnation: Incarnation, store: LoadStore, interval_ms: u64) -> Self {
        Self {
            node,
            incarnation,
            store,
            interval_ms: interval_ms.max(1),
            last_at_ms: None,
            last_snapshot: None,
        }
    }

    /// Node whose report this writes.
    #[must_use]
    pub fn node(&self) -> &NodeId {
        &self.node
    }

    /// Writer incarnation recorded in every report.
    #[must_use]
    pub fn incarnation(&self) -> Incarnation {
        self.incarnation
    }

    /// Load store used for writes.
    #[must_use]
    pub fn store(&self) -> &LoadStore {
        &self.store
    }

    /// Monotonic time of the last successful report, if any.
    #[must_use]
    pub fn last_at_ms(&self) -> Option<u64> {
        self.last_at_ms
    }

    /// Refresh state sizes, compute rates from the previous snapshot, and write
    /// the EWMA-smoothed report.
    ///
    /// Calling this directly with a fake monotonic clock is the test seam; the
    /// background loop just calls it every [`LOAD_REPORT_INTERVAL_MS`].
    pub async fn report(
        &mut self,
        manager: &ShardManager<SharedStore>,
        now_monotonic_ms: u64,
    ) -> Result<LoadReport, DaemonError> {
        manager.refresh_state_bytes().await;
        let snapshot = manager.load_snapshot();
        let elapsed_ms = self.last_at_ms.map_or(self.interval_ms, |previous| {
            now_monotonic_ms.saturating_sub(previous)
        });
        let report = build_load_report(
            &self.node,
            self.incarnation,
            &snapshot,
            self.last_snapshot.as_ref(),
            elapsed_ms,
        );
        let smoothed = self.store.write_smoothed(report).await?;
        self.last_at_ms = Some(now_monotonic_ms);
        self.last_snapshot = Some(snapshot);
        Ok(smoothed)
    }
}
