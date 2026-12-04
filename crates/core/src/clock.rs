//! Time as an injectable interface.
//!
//! Correctness never depends on comparing wall clocks between machines. Leases
//! use each observer's own monotonic clock; the wall clock is only used for
//! operator-facing things such as reserve windows and metrics.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

pub trait Clock: Send + Sync {
    /// Milliseconds since the Unix epoch. May jump.
    fn wall_millis(&self) -> u64;

    /// Monotonically non-decreasing milliseconds. Used for staleness.
    fn monotonic_millis(&self) -> u64;
}

/// A clock backed by the host.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn wall_millis(&self) -> u64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0)
    }

    fn monotonic_millis(&self) -> u64 {
        // A process-wide origin keeps the value monotonic for the whole process
        // and small enough for tests to reason about.
        static ORIGIN: std::sync::OnceLock<std::time::Instant> = std::sync::OnceLock::new();
        let origin = ORIGIN.get_or_init(std::time::Instant::now);
        origin.elapsed().as_millis() as u64
    }
}

/// A manually advanced clock for deterministic simulation.
#[derive(Clone, Debug, Default)]
pub struct FakeClock {
    inner: Arc<FakeClockInner>,
}

#[derive(Debug, Default)]
struct FakeClockInner {
    wall: AtomicU64,
    monotonic: AtomicU64,
}

impl FakeClock {
    pub fn new(wall_millis: u64) -> Self {
        let clock = Self::default();
        clock.inner.wall.store(wall_millis, Ordering::SeqCst);
        clock
    }

    /// Advances both clocks together.
    pub fn advance(&self, millis: u64) {
        self.inner.wall.fetch_add(millis, Ordering::SeqCst);
        self.inner.monotonic.fetch_add(millis, Ordering::SeqCst);
    }

    /// Moves the wall clock without moving the monotonic clock. Used to test
    /// that correctness does not depend on wall-clock agreement.
    pub fn jump_wall(&self, delta_millis: i64) {
        if delta_millis >= 0 {
            self.inner
                .wall
                .fetch_add(delta_millis as u64, Ordering::SeqCst);
        } else {
            self.inner
                .wall
                .fetch_sub(delta_millis.unsigned_abs(), Ordering::SeqCst);
        }
    }
}

impl Clock for FakeClock {
    fn wall_millis(&self) -> u64 {
        self.inner.wall.load(Ordering::SeqCst)
    }

    fn monotonic_millis(&self) -> u64 {
        self.inner.monotonic.load(Ordering::SeqCst)
    }
}
