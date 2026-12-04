//! Per-node load reports at `nodes/<node>/load`.
//!
//! A report is one replaceable JSON object per node, written by the node every
//! ten seconds (cadence is caller-driven; this crate only provides the object
//! format and EWMA smoothing). The shape is the one in
//! `docs/bucket-layout.md`:
//!
//! ```json
//! {
//!   "node": "n3",
//!   "incarnation": 7,
//!   "window_ms": 10000,
//!   "shards": {
//!     "17": {"events_per_s": 1200.0, "bytes_per_s": 90000.0,
//!            "cpu_s_per_s": 0.02, "state_bytes": 1048576, "upload_lag_ms": 40}
//!   }
//! }
//! ```
//!
//! Reports are deliberately forgiving on read: missing optional fields decode
//! as zero, and a missing object is `Ok(None)`. A malformed body, or a body with
//! a non-finite or negative metric, is a typed [`BalancerError`] and never a
//! panic.

use std::collections::BTreeMap;
use std::sync::Arc;

use aggbalancer_core::{Incarnation, NodeId, ObjectMeta, ObjectStore, ShardId};
use serde::{Deserialize, Serialize};

use crate::error::BalancerError;

/// Prefix containing node objects.
pub const LOAD_PREFIX: &str = "nodes/";
/// Suffix of a node's load report.
pub const LOAD_SUFFIX: &str = "/load";
/// Weight of the newest sample in [`LoadReport::smooth`] when not configured.
pub const DEFAULT_EWMA_ALPHA: f64 = 0.5;

/// Object key for a node's load report.
#[must_use]
pub fn load_key(node: &NodeId) -> String {
    format!("{LOAD_PREFIX}{}{LOAD_SUFFIX}", node.as_ref())
}

/// Which reported metric is used as a shard's scalar cost.
///
/// The balancer compares a node's cost against its weight. Different workloads
/// care about different resources, so the metric is configurable through
/// [`crate::BalancerSettings::load_metric`].
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LoadMetric {
    /// CPU-seconds per second, the default capacity proxy.
    #[default]
    CpuSecondsPerSecond,
    /// Event throughput.
    EventsPerSecond,
    /// Byte throughput.
    BytesPerSecond,
    /// Resident state size.
    StateBytes,
}

impl LoadMetric {
    /// The scalar cost of one shard under this metric.
    #[must_use]
    pub fn cost(self, load: &ShardLoad) -> f64 {
        match self {
            Self::CpuSecondsPerSecond => load.cpu_s_per_s,
            Self::EventsPerSecond => load.events_per_s,
            Self::BytesPerSecond => load.bytes_per_s,
            Self::StateBytes => load.state_bytes as f64,
        }
    }
}

/// One shard's contribution to a node's report.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct ShardLoad {
    #[serde(default)]
    pub events_per_s: f64,
    #[serde(default)]
    pub bytes_per_s: f64,
    #[serde(default)]
    pub cpu_s_per_s: f64,
    #[serde(default)]
    pub state_bytes: u64,
    #[serde(default)]
    pub upload_lag_ms: u64,
}

impl ShardLoad {
    /// Validates every metric. Values must be finite and non-negative.
    pub fn validate(&self, node: &NodeId, shard: ShardId) -> Result<(), BalancerError> {
        for (field, value) in [
            ("events_per_s", self.events_per_s),
            ("bytes_per_s", self.bytes_per_s),
            ("cpu_s_per_s", self.cpu_s_per_s),
        ] {
            if !value.is_finite() || value < 0.0 {
                return Err(BalancerError::InvalidLoadValue {
                    node: node.clone(),
                    shard,
                    field,
                    value,
                });
            }
        }
        Ok(())
    }

    fn blend(&self, previous: &ShardLoad, alpha: f64) -> ShardLoad {
        let mix = |new: f64, old: f64| alpha * new + (1.0 - alpha) * old;
        ShardLoad {
            events_per_s: mix(self.events_per_s, previous.events_per_s),
            bytes_per_s: mix(self.bytes_per_s, previous.bytes_per_s),
            cpu_s_per_s: mix(self.cpu_s_per_s, previous.cpu_s_per_s),
            state_bytes: round_u64(mix(self.state_bytes as f64, previous.state_bytes as f64)),
            upload_lag_ms: round_u64(mix(
                self.upload_lag_ms as f64,
                previous.upload_lag_ms as f64,
            )),
        }
    }
}

fn round_u64(value: f64) -> u64 {
    if !value.is_finite() || value <= 0.0 {
        0
    } else if value >= u64::MAX as f64 {
        u64::MAX
    } else {
        value.round() as u64
    }
}

/// One node's load report.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct LoadReport {
    pub node: NodeId,
    #[serde(default)]
    pub incarnation: Incarnation,
    pub window_ms: u64,
    #[serde(default)]
    pub shards: BTreeMap<ShardId, ShardLoad>,
}

impl LoadReport {
    /// Validates the window and every shard entry.
    pub fn validate(&self) -> Result<(), BalancerError> {
        if self.window_ms == 0 {
            return Err(BalancerError::InvalidLoadReport {
                node: self.node.clone(),
                message: "window_ms must be greater than zero".to_owned(),
            });
        }
        for (shard, load) in &self.shards {
            load.validate(&self.node, *shard)?;
        }
        Ok(())
    }

    /// Smooths this report against the previous report for the same node.
    ///
    /// `alpha` is the weight of the new sample: `next = alpha * new +
    /// (1 - alpha) * previous`. A previous report from a different incarnation
    /// is ignored (a restarted node starts a fresh series), as is the absence of
    /// a previous report. Shards that only existed in the previous report are
    /// dropped; shards new in this report take their current value.
    pub fn smooth(
        &self,
        previous: Option<&LoadReport>,
        alpha: f64,
    ) -> Result<LoadReport, BalancerError> {
        validate_alpha(alpha)?;
        self.validate()?;

        let Some(previous) = previous else {
            return Ok(self.clone());
        };
        if previous.node != self.node || previous.incarnation != self.incarnation {
            return Ok(self.clone());
        }

        let mut shards = BTreeMap::new();
        for (shard, load) in &self.shards {
            let smoothed = match previous.shards.get(shard) {
                Some(old) => load.blend(old, alpha),
                None => load.clone(),
            };
            shards.insert(*shard, smoothed);
        }

        let report = LoadReport {
            node: self.node.clone(),
            incarnation: self.incarnation,
            window_ms: self.window_ms,
            shards,
        };
        report.validate()?;
        Ok(report)
    }
}

fn validate_alpha(alpha: f64) -> Result<(), BalancerError> {
    if !alpha.is_finite() || alpha <= 0.0 || alpha > 1.0 {
        return Err(BalancerError::Config(format!(
            "EWMA alpha must be finite and in (0, 1], got {alpha}"
        )));
    }
    Ok(())
}

/// A report object that could not be used during a lenient listing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SkippedLoadReport {
    pub key: String,
    pub reason: String,
}

/// Result of [`LoadStore::list_lenient`].
#[derive(Clone, Debug, Default, PartialEq)]
pub struct LoadReportListing {
    pub reports: Vec<LoadReport>,
    pub skipped: Vec<SkippedLoadReport>,
}

/// Reads, writes and lists load reports through the object-store seam.
///
/// Writes are unconditional: a newer report simply replaces the old object.
/// The optional EWMA alpha is used by [`write_smoothed`](Self::write_smoothed).
#[derive(Clone)]
pub struct LoadStore {
    store: Arc<dyn ObjectStore>,
    alpha: f64,
}

impl LoadStore {
    /// Creates a store using [`DEFAULT_EWMA_ALPHA`].
    #[must_use]
    pub fn new(store: Arc<dyn ObjectStore>) -> Self {
        Self {
            store,
            alpha: DEFAULT_EWMA_ALPHA,
        }
    }

    /// Creates a store with a custom EWMA alpha in `(0, 1]`.
    pub fn with_alpha(store: Arc<dyn ObjectStore>, alpha: f64) -> Result<Self, BalancerError> {
        validate_alpha(alpha)?;
        Ok(Self { store, alpha })
    }

    /// EWMA alpha used by [`write_smoothed`](Self::write_smoothed).
    #[must_use]
    pub fn alpha(&self) -> f64 {
        self.alpha
    }

    /// Reads one node's report. A missing object is `Ok(None)`.
    pub async fn read(&self, node: &NodeId) -> Result<Option<LoadReport>, BalancerError> {
        let key = load_key(node);
        let Some(object) = self.store.get(&key).await? else {
            return Ok(None);
        };
        decode_report(&key, &object.data).map(Some)
    }

    /// Reads one node's report, returning [`BalancerError::MissingLoadReport`]
    /// when it does not exist.
    pub async fn read_required(&self, node: &NodeId) -> Result<LoadReport, BalancerError> {
        self.read(node)
            .await?
            .ok_or_else(|| BalancerError::MissingLoadReport { node: node.clone() })
    }

    /// Lists every well-formed report. The first malformed report is an error;
    /// use [`list_lenient`](Self::list_lenient) to skip malformed entries.
    pub async fn list(&self) -> Result<Vec<LoadReport>, BalancerError> {
        let listing = self.list_lenient().await?;
        if let Some(skipped) = listing.skipped.into_iter().next() {
            return Err(BalancerError::MalformedLoadReport {
                key: skipped.key,
                message: skipped.reason,
            });
        }
        Ok(listing.reports)
    }

    /// Lists all reports, skipping objects that are missing or malformed.
    ///
    /// Object-store errors other than a disappeared object are still returned,
    /// because they indicate the listing itself is unreliable.
    pub async fn list_lenient(&self) -> Result<LoadReportListing, BalancerError> {
        let mut keys: Vec<String> = self
            .store
            .list(LOAD_PREFIX)
            .await?
            .into_iter()
            .map(|meta: ObjectMeta| meta.key)
            .filter(|key| key.starts_with(LOAD_PREFIX) && key.ends_with(LOAD_SUFFIX))
            .collect();
        keys.sort_unstable();
        keys.dedup();

        let mut listing = LoadReportListing::default();
        for key in keys {
            match self.store.get(&key).await? {
                Some(object) => match decode_report(&key, &object.data) {
                    Ok(report) => listing.reports.push(report),
                    Err(error) => listing.skipped.push(SkippedLoadReport {
                        key,
                        reason: error.to_string(),
                    }),
                },
                None => listing.skipped.push(SkippedLoadReport {
                    key,
                    reason: "report disappeared while listing".to_owned(),
                }),
            }
        }
        Ok(listing)
    }

    /// Validates and writes a report unconditionally.
    pub async fn write(&self, report: &LoadReport) -> Result<ObjectMeta, BalancerError> {
        report.validate()?;
        let body = serde_json::to_vec(report)?;
        Ok(self.store.put(&load_key(&report.node), body).await?)
    }

    /// Smooths `report` against the currently stored report for the same node,
    /// writes the result and returns the smoothed report that was stored.
    ///
    /// A missing previous report starts a new series. A malformed previous
    /// report is a typed error rather than silently overwriting history.
    pub async fn write_smoothed(&self, report: LoadReport) -> Result<LoadReport, BalancerError> {
        report.validate()?;
        let previous = self.read(&report.node).await?;
        let smoothed = report.smooth(previous.as_ref(), self.alpha)?;
        self.write(&smoothed).await?;
        Ok(smoothed)
    }
}

fn decode_report(key: &str, data: &[u8]) -> Result<LoadReport, BalancerError> {
    let report: LoadReport =
        serde_json::from_slice(data).map_err(|error| BalancerError::MalformedLoadReport {
            key: key.to_owned(),
            message: error.to_string(),
        })?;
    report.validate()?;
    Ok(report)
}
