//! Controller balancer hook and its Prometheus counters.
//!
//! The coordination crate owns the controller policy but deliberately knows
//! nothing about load reports. This module adapts [`aggbalancer_balancer`] to
//! the [`BalancerHook`] seam:
//!
//! * one [`Balancer`] is kept across reconciles, so its move history enforces
//!   the per-minute cap and per-shard cooldown;
//! * reports are read from the object store with `decide_from_store`;
//! * an empty decision returns `None`, which leaves the ring version untouched
//!   and therefore does not churn the ring;
//! * non-empty decisions are returned as [`BalancerChange::Overrides`] and the
//!   controller applies them through its normal ring compare-and-swap.
//!
//! The reported metric is events per second: the daemon currently measures
//! events and payload bytes, not CPU time, so the default balancer metric must
//! match the metric that is actually populated.

use std::sync::Arc;

use aggbalancer_balancer::{Balancer, BalancerDecision, BalancerSettings, LoadMetric, LoadStore};
use aggbalancer_coord::{BalancerChange, BalancerContext, BalancerHook, CoordError};
use aggbalancer_core::{Clock, ObjectStore};
use aggbalancer_metrics::Metrics;
use async_trait::async_trait;
use prometheus::{IntCounter, Registry, TextEncoder};
use tokio::sync::Mutex;

/// Prometheus counters for balancer moves.
///
/// The core metric set (`aggbalancer-metrics`) predates the balancer and has no
/// move counters, so the daemon owns these two extra families and appends them
/// to `GET /metrics`.
#[derive(Clone)]
pub struct BalancerMetrics {
    inner: Arc<BalancerMetricsInner>,
}

struct BalancerMetricsInner {
    registry: Registry,
    moves_proposed: IntCounter,
    moves_applied: IntCounter,
}

impl std::fmt::Debug for BalancerMetrics {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BalancerMetrics")
            .finish_non_exhaustive()
    }
}

impl BalancerMetrics {
    /// Create the metric families in a private registry.
    pub fn try_new() -> Result<Self, prometheus::Error> {
        let registry = Registry::new();
        let moves_proposed = IntCounter::new(
            "aggbalancer_balancer_moves_proposed_total",
            "Shard moves proposed by the load balancer.",
        )?;
        let moves_applied = IntCounter::new(
            "aggbalancer_balancer_moves_applied_total",
            "Shard moves handed to the controller for application.",
        )?;
        registry.register(Box::new(moves_proposed.clone()))?;
        registry.register(Box::new(moves_applied.clone()))?;
        Ok(Self {
            inner: Arc::new(BalancerMetricsInner {
                registry,
                moves_proposed,
                moves_applied,
            }),
        })
    }

    /// Create the families, panicking only if the static definitions are
    /// invalid (which is covered by a unit test).
    #[must_use]
    pub fn new() -> Self {
        Self::try_new().expect("static balancer metric names are valid and unique")
    }

    /// Record one decision. A move is counted as applied once the hook returns
    /// it to the controller; a failed ring compare-and-swap can therefore
    /// overcount by at most one reconcile's moves.
    pub fn record(&self, decision: &BalancerDecision) {
        let moves = decision.moves.len() as u64;
        if moves == 0 {
            return;
        }
        self.inner.moves_proposed.inc_by(moves);
        self.inner.moves_applied.inc_by(moves);
    }

    /// Total moves proposed by this process.
    #[must_use]
    pub fn moves_proposed(&self) -> u64 {
        self.inner.moves_proposed.get()
    }

    /// Total moves returned to the controller by this process.
    #[must_use]
    pub fn moves_applied(&self) -> u64 {
        self.inner.moves_applied.get()
    }

    /// Render the extra families in Prometheus text exposition format.
    #[must_use]
    pub fn render(&self) -> String {
        TextEncoder::new()
            .encode_to_string(&self.inner.registry.gather())
            .expect("registered balancer metrics are valid")
    }
}

impl Default for BalancerMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// [`BalancerHook`] backed by a stateful [`Balancer`].
pub struct BalancerAdapter {
    balancer: Mutex<Balancer>,
    store: Arc<dyn ObjectStore>,
    clock: Arc<dyn Clock>,
    metrics: Metrics,
    balancer_metrics: BalancerMetrics,
}

impl BalancerAdapter {
    /// Create an adapter using the daemon's default settings.
    ///
    /// The load metric is events per second because that is what the daemon's
    /// reporter measures. Use [`BalancerAdapter::new_with_balancer`] in tests
    /// or when a deployment wants a different metric.
    pub fn new(
        store: Arc<dyn ObjectStore>,
        clock: Arc<dyn Clock>,
        metrics: Metrics,
        balancer_metrics: BalancerMetrics,
    ) -> Result<Self, aggbalancer_balancer::BalancerError> {
        let settings = BalancerSettings {
            load_metric: LoadMetric::EventsPerSecond,
            ..BalancerSettings::default()
        };
        let balancer = Balancer::with_settings(settings)?;
        Ok(Self::new_with_balancer(
            balancer,
            store,
            clock,
            metrics,
            balancer_metrics,
        ))
    }

    /// Create an adapter around an explicitly configured balancer.
    #[must_use]
    pub fn new_with_balancer(
        balancer: Balancer,
        store: Arc<dyn ObjectStore>,
        clock: Arc<dyn Clock>,
        metrics: Metrics,
        balancer_metrics: BalancerMetrics,
    ) -> Self {
        Self {
            balancer: Mutex::new(balancer),
            store,
            clock,
            metrics,
            balancer_metrics,
        }
    }

    /// Extra Prometheus counters owned by this adapter.
    #[must_use]
    pub fn balancer_metrics(&self) -> &BalancerMetrics {
        &self.balancer_metrics
    }

    /// Shared core metric set updated by this adapter.
    #[must_use]
    pub fn metrics(&self) -> &Metrics {
        &self.metrics
    }
}

impl std::fmt::Debug for BalancerAdapter {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BalancerAdapter")
            .finish_non_exhaustive()
    }
}

#[async_trait]
impl BalancerHook for BalancerAdapter {
    async fn balance(
        &self,
        context: BalancerContext,
    ) -> Result<Option<BalancerChange>, CoordError> {
        let now = self.clock.monotonic_millis();
        let loads = LoadStore::new(Arc::clone(&self.store));
        let mut balancer = self.balancer.lock().await;
        let decision = balancer
            .decide_from_store(&context.ring, &loads, now)
            .await
            .map_err(|error| CoordError::InvalidRing(format!("balancer: {error}")))?;

        self.metrics.set_imbalance_ratio(decision.imbalance_before);
        self.metrics
            .set_desired_nodes(u64::from(decision.desired_nodes));
        self.balancer_metrics.record(&decision);

        if decision.is_empty() {
            return Ok(None);
        }

        // The controller applies this decision through its own ring CAS. Record
        // it with the balancer so the local move history/cooldown reflects it.
        balancer.record_applied(&decision);
        Ok(Some(BalancerChange::Overrides(decision.overrides)))
    }
}
