//! Deterministic fault injection for object stores.
//!
//! [`FaultyStore`] wraps any [`ObjectStore`] and applies a [`FaultPlan`]. The
//! same seed plus the same sequence of calls produces the same fault pattern,
//! which makes simulation failures replayable.
//!
//! Faults are:
//!
//! * a delay before an operation,
//! * a failure before the inner store is touched, and
//! * a "lost response": the inner write succeeds, but the caller receives an
//!   error. This is the important split-brain case for the coordinator: a
//!   writer may believe a write failed when the object is actually present.
//!
//! Counters (`fail_next`, `lost_response_next`) are deterministic even without
//! the seed. Probability rules use a small seeded PRNG (SplitMix64). Because
//! concurrent callers may reach the wrapper in different orders, replay is
//! deterministic for a deterministic call order, as in the single-threaded
//! simulation harness.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Duration;

use aggbalancer_core::object_store::StoreResult;
use aggbalancer_core::{Object, ObjectMeta, ObjectStore, PutOutcome, StoreError};
use async_trait::async_trait;

/// An operation exposed by [`ObjectStore`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Operation {
    Get,
    GetRange,
    PutIfAbsent,
    PutIfMatch,
    Put,
    List,
    Delete,
}

impl Operation {
    /// Whether this operation can modify the store.
    #[must_use]
    pub fn is_write(self) -> bool {
        matches!(
            self,
            Self::PutIfAbsent | Self::PutIfMatch | Self::Put | Self::Delete
        )
    }
}

/// A replayable description of faults to inject.
///
/// Build one with [`FaultPlan::seeded`] and the chainable `with_*` methods.
#[derive(Clone, Debug)]
pub struct FaultPlan {
    seed: u64,
    delay_all: Option<Duration>,
    delays: BTreeMap<Operation, Duration>,
    fail_next: u64,
    fail_next_for: BTreeMap<Operation, u64>,
    fail_probability: BTreeMap<Operation, f64>,
    lost_next: u64,
    lost_next_for: BTreeMap<Operation, u64>,
    lost_probability: BTreeMap<Operation, f64>,
}

impl Default for FaultPlan {
    fn default() -> Self {
        Self::seeded(0)
    }
}

impl FaultPlan {
    /// Creates a plan with no faults and a seed for probability rules.
    #[must_use]
    pub fn seeded(seed: u64) -> Self {
        Self {
            seed,
            delay_all: None,
            delays: BTreeMap::new(),
            fail_next: 0,
            fail_next_for: BTreeMap::new(),
            fail_probability: BTreeMap::new(),
            lost_next: 0,
            lost_next_for: BTreeMap::new(),
            lost_probability: BTreeMap::new(),
        }
    }

    /// Returns the seed used by probability rules.
    #[must_use]
    pub fn seed(&self) -> u64 {
        self.seed
    }

    /// Delays every operation.
    #[must_use]
    pub fn with_delay_all(mut self, delay: Duration) -> Self {
        self.delay_all = Some(delay);
        self
    }

    /// Delays one operation kind. A per-operation delay overrides
    /// [`Self::with_delay_all`].
    #[must_use]
    pub fn with_delay(mut self, operation: Operation, delay: Duration) -> Self {
        self.delays.insert(operation, delay);
        self
    }

    /// Fails the next `count` operations of any kind, before they reach the
    /// inner store.
    #[must_use]
    pub fn with_fail_next(mut self, count: u64) -> Self {
        self.fail_next = count;
        self
    }

    /// Fails the next `count` occurrences of `operation`, before they reach the
    /// inner store.
    #[must_use]
    pub fn with_fail_next_for(mut self, operation: Operation, count: u64) -> Self {
        self.fail_next_for.insert(operation, count);
        self
    }

    /// Fails an operation with probability `probability`, using the seeded
    /// PRNG. Values outside `0.0..=1.0` are clamped.
    #[must_use]
    pub fn with_fail_probability(mut self, operation: Operation, probability: f64) -> Self {
        self.fail_probability.insert(operation, probability);
        self
    }

    /// Makes the next `count` successful writes report an error after the
    /// inner write has committed ("lost response").
    #[must_use]
    pub fn with_lost_response_next(mut self, count: u64) -> Self {
        self.lost_next = count;
        self
    }

    /// Makes the next `count` successful writes of `operation` report an error
    /// after the inner write has committed.
    #[must_use]
    pub fn with_lost_response_next_for(mut self, operation: Operation, count: u64) -> Self {
        self.lost_next_for.insert(operation, count);
        self
    }

    /// Reports a lost response for a successful write with the given
    /// probability, using the seeded PRNG.
    #[must_use]
    pub fn with_lost_response_probability(
        mut self,
        operation: Operation,
        probability: f64,
    ) -> Self {
        self.lost_probability.insert(operation, probability);
        self
    }

    fn delay_for(&self, operation: Operation) -> Option<Duration> {
        self.delays.get(&operation).copied().or(self.delay_all)
    }
}

struct FaultState {
    rng: SplitMix64,
    fail_next: u64,
    fail_next_for: BTreeMap<Operation, u64>,
    lost_next: u64,
    lost_next_for: BTreeMap<Operation, u64>,
}

impl FaultState {
    fn new(plan: &FaultPlan) -> Self {
        Self {
            rng: SplitMix64::new(plan.seed),
            fail_next: plan.fail_next,
            fail_next_for: plan.fail_next_for.clone(),
            lost_next: plan.lost_next,
            lost_next_for: plan.lost_next_for.clone(),
        }
    }
}

/// SplitMix64: tiny, deterministic and dependency-free.
struct SplitMix64 {
    state: u64,
}

impl SplitMix64 {
    fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    fn next_u64(&mut self) -> u64 {
        self.state = self.state.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.state;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in `[0, 1)`.
    fn next_unit(&mut self) -> f64 {
        // Use the top 53 bits, like a standard f64 generator.
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// Wraps another store and injects the faults described by a [`FaultPlan`].
pub struct FaultyStore<'a, S: ?Sized> {
    inner: &'a S,
    plan: FaultPlan,
    state: Mutex<FaultState>,
}

impl<'a, S: ?Sized> FaultyStore<'a, S> {
    /// Wraps `inner`.
    #[must_use]
    pub fn new(inner: &'a S, plan: FaultPlan) -> Self {
        let state = FaultState::new(&plan);
        Self {
            inner,
            plan,
            state: Mutex::new(state),
        }
    }

    /// Returns the wrapped store.
    #[must_use]
    pub fn inner(&self) -> &S {
        self.inner
    }

    /// Returns the plan in use.
    #[must_use]
    pub fn plan(&self) -> &FaultPlan {
        &self.plan
    }

    fn with_state<T>(&self, f: impl FnOnce(&mut FaultState) -> T) -> T {
        match self.state.lock() {
            Ok(mut state) => f(&mut state),
            Err(poisoned) => f(&mut poisoned.into_inner()),
        }
    }

    async fn before(&self, operation: Operation) -> StoreResult<()> {
        if let Some(delay) = self.plan.delay_for(operation) {
            tokio::time::sleep(delay).await;
        }

        let fail = self.with_state(|state| {
            let mut fail = take_counter(&mut state.fail_next, &mut state.fail_next_for, operation);
            if let Some(probability) = self.plan.fail_probability.get(&operation) {
                fail |= state.rng.next_unit() < probability.clamp(0.0, 1.0);
            }
            fail
        });

        if fail {
            Err(StoreError::Injected(format!(
                "injected failure before {operation:?}"
            )))
        } else {
            Ok(())
        }
    }

    fn after_success<T>(&self, operation: Operation, value: T) -> StoreResult<T> {
        if !operation.is_write() {
            return Ok(value);
        }
        let lose = self.with_state(|state| {
            let mut lose = take_counter(&mut state.lost_next, &mut state.lost_next_for, operation);
            if let Some(probability) = self.plan.lost_probability.get(&operation) {
                lose |= state.rng.next_unit() < probability.clamp(0.0, 1.0);
            }
            lose
        });
        if lose {
            Err(StoreError::Injected(format!(
                "injected lost response after {operation:?}"
            )))
        } else {
            Ok(value)
        }
    }
}

fn take_counter(
    global: &mut u64,
    per_operation: &mut BTreeMap<Operation, u64>,
    operation: Operation,
) -> bool {
    if *global > 0 {
        *global -= 1;
        return true;
    }
    if let Some(remaining) = per_operation.get_mut(&operation)
        && *remaining > 0
    {
        *remaining -= 1;
        return true;
    }
    false
}

#[async_trait]
impl<S: ObjectStore + ?Sized> ObjectStore for FaultyStore<'_, S> {
    async fn get(&self, key: &str) -> StoreResult<Option<Object>> {
        self.before(Operation::Get).await?;
        self.inner.get(key).await
    }

    async fn get_range(&self, key: &str, start: u64, end: u64) -> StoreResult<Option<Vec<u8>>> {
        self.before(Operation::GetRange).await?;
        self.inner.get_range(key, start, end).await
    }

    async fn put_if_absent(&self, key: &str, data: Vec<u8>) -> StoreResult<PutOutcome> {
        self.before(Operation::PutIfAbsent).await?;
        let result = self.inner.put_if_absent(key, data).await;
        match result {
            Ok(outcome @ PutOutcome::Stored(_)) => {
                self.after_success(Operation::PutIfAbsent, outcome)
            }
            other => other,
        }
    }

    async fn put_if_match(&self, key: &str, data: Vec<u8>, etag: &str) -> StoreResult<PutOutcome> {
        self.before(Operation::PutIfMatch).await?;
        let result = self.inner.put_if_match(key, data, etag).await;
        match result {
            Ok(outcome @ PutOutcome::Stored(_)) => {
                self.after_success(Operation::PutIfMatch, outcome)
            }
            other => other,
        }
    }

    async fn put(&self, key: &str, data: Vec<u8>) -> StoreResult<ObjectMeta> {
        self.before(Operation::Put).await?;
        let result = self.inner.put(key, data).await?;
        self.after_success(Operation::Put, result)
    }

    async fn list(&self, prefix: &str) -> StoreResult<Vec<ObjectMeta>> {
        self.before(Operation::List).await?;
        self.inner.list(prefix).await
    }

    async fn delete(&self, key: &str) -> StoreResult<()> {
        self.before(Operation::Delete).await?;
        let result = self.inner.delete(key).await?;
        self.after_success(Operation::Delete, result)
    }
}
