//! Scenario helper: build a four-node sim, schedule a workload and faults, run
//! it, and return a report.
//!
//! Fault times without an explicit `at_ms` are drawn from the simulator's
//! seeded RNG, so the whole scenario remains reproducible from its seed.

use rand::{Rng, RngExt};

use crate::error::{Result, SimError};
use crate::fault::{FaultKind, ScheduledFault};
use crate::invariant::ReplayBudget;
use crate::model::{ClusterModel, ModelConfig};
use crate::runtime::RuntimeCluster;
use crate::sim::{Sim, SimConfig, SimReport, WorkloadConfig};

/// A fault to apply, optionally pinned to a simulated millisecond.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ScenarioFault {
    pub at_ms: Option<u64>,
    pub kind: FaultKind,
}

impl ScenarioFault {
    pub const fn auto(kind: FaultKind) -> Self {
        Self { at_ms: None, kind }
    }

    pub const fn at(at_ms: u64, kind: FaultKind) -> Self {
        Self {
            at_ms: Some(at_ms),
            kind,
        }
    }
}

/// Scenario configuration.
#[derive(Clone, Debug, PartialEq)]
pub struct ScenarioConfig {
    pub seed: u64,
    pub shard_count: u32,
    pub node_count: usize,
    pub workload: WorkloadConfig,
    pub faults: Vec<ScenarioFault>,
    /// Faults without an explicit time are placed uniformly in this window.
    pub fault_window_ms: u64,
    pub max_steps: u64,
    pub model: ModelConfig,
    pub replay_budget: ReplayBudget,
    pub store_seed: u64,
    /// Drive real `ShardManager` instances instead of the model-level cluster.
    pub runtime: bool,
}

impl ScenarioConfig {
    pub fn new(seed: u64) -> Self {
        Self {
            seed,
            shard_count: 256,
            node_count: 4,
            workload: WorkloadConfig::default(),
            faults: Vec::new(),
            fault_window_ms: 5_000,
            max_steps: 1_000_000,
            model: ModelConfig::default(),
            replay_budget: ReplayBudget::default(),
            store_seed: seed,
            runtime: false,
        }
    }
}

impl Default for ScenarioConfig {
    fn default() -> Self {
        Self::new(0)
    }
}

/// Builder for a deterministic scenario.
#[derive(Clone, Debug, PartialEq)]
pub struct Scenario {
    config: ScenarioConfig,
}

impl Scenario {
    pub fn new(seed: u64) -> Self {
        Self {
            config: ScenarioConfig::new(seed),
        }
    }

    /// A scenario that drives four real `ShardManager` instances over a shared
    /// fault-injected `MemoryStore` and a fake clock.
    pub fn runtime(seed: u64) -> Self {
        let mut scenario = Self::new(seed);
        scenario.config.runtime = true;
        scenario
    }

    /// Switch an existing scenario to the real shard runtime.
    pub fn with_runtime(mut self) -> Self {
        self.config.runtime = true;
        self
    }

    pub fn with_events(mut self, events: u64) -> Self {
        self.config.workload.events = events;
        self
    }

    pub fn with_shard_count(mut self, shard_count: u32) -> Self {
        self.config.shard_count = shard_count;
        self
    }

    pub fn with_node_count(mut self, node_count: usize) -> Self {
        self.config.node_count = node_count;
        self
    }

    pub fn with_batch_max(mut self, batch_max: usize) -> Self {
        self.config.workload.batch_max = batch_max;
        self
    }

    pub fn with_fsync_every(mut self, every: u64) -> Self {
        self.config.workload.fsync_every = Some(every);
        self
    }

    pub fn with_fault(mut self, kind: FaultKind) -> Self {
        self.config.faults.push(ScenarioFault::auto(kind));
        self
    }

    pub fn with_fault_at(mut self, at_ms: u64, kind: FaultKind) -> Self {
        self.config.faults.push(ScenarioFault::at(at_ms, kind));
        self
    }

    pub fn with_fault_window(mut self, window_ms: u64) -> Self {
        self.config.fault_window_ms = window_ms;
        self
    }

    pub fn with_max_steps(mut self, max_steps: u64) -> Self {
        self.config.max_steps = max_steps;
        self
    }

    pub fn with_model(mut self, model: ModelConfig) -> Self {
        self.config.model = model;
        self
    }

    pub fn with_replay_budget(mut self, budget: ReplayBudget) -> Self {
        self.config.replay_budget = budget;
        self
    }

    pub fn with_store_seed(mut self, seed: u64) -> Self {
        self.config.store_seed = seed;
        self
    }

    pub fn config(&self) -> &ScenarioConfig {
        &self.config
    }

    /// Builds and runs the scenario.
    pub async fn run(self) -> Result<SimReport> {
        let config = self.config;
        let sim_config = SimConfig {
            shard_count: config.shard_count,
            node_count: config.node_count,
            store_seed: config.store_seed,
            replay_budget: config.replay_budget,
            model: config.model.clone(),
            ..SimConfig::default()
        };
        if config.runtime {
            let model = RuntimeCluster::from_sim_config(&sim_config).await?;
            let sim = Sim::with_model(config.seed, sim_config, model).await?;
            drive(sim, config).await
        } else {
            let sim = Sim::with_config(config.seed, sim_config).await?;
            drive(sim, config).await
        }
    }
}

async fn drive<M: ClusterModel>(mut sim: Sim<M>, config: ScenarioConfig) -> Result<SimReport> {
    sim.schedule_workload(&config.workload);

    for fault in config.faults {
        let at_ms = match fault.at_ms {
            Some(at_ms) => at_ms,
            None => {
                let window = config.fault_window_ms;
                let start = config.workload.start_ms;
                if window == 0 {
                    start
                } else {
                    let rng = sim.rng_mut();
                    start.saturating_add(rng.random_range(0..=window))
                }
            }
        };
        sim.schedule_fault(ScheduledFault::new(at_ms, fault.kind));
    }

    let summary = sim.run_until_idle(config.max_steps).await?;
    if summary.hit_step_limit {
        return Err(SimError::Scenario(format!(
            "scenario exceeded {} steps with {} events still queued",
            config.max_steps,
            sim.queue_len()
        )));
    }
    Ok(sim.report())
}
