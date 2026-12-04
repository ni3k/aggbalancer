//! Snapshot trigger policy.
//!
//! The policy is pure and caller-driven: the owner passes the shard's bytes
//! written since the last snapshot, the monotonic milliseconds since then, and
//! whether the shard changed at all. Nothing here reads a clock.

/// Default trigger: more than 64 MiB of that shard's log since the last
/// snapshot.
pub const DEFAULT_MAX_LOG_BYTES: u64 = 64 * 1024 * 1024;

/// Default trigger: 60 seconds since the last snapshot.
pub const DEFAULT_MAX_INTERVAL_MS: u64 = 60_000;

/// When the shard owner should write a new snapshot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SnapshotPolicy {
    /// Take a snapshot once the shard's log has grown past this many bytes
    /// since the last one.
    pub max_log_bytes: u64,
    /// Take a snapshot once this many milliseconds have elapsed since the last
    /// one.
    pub max_interval_ms: u64,
}

impl Default for SnapshotPolicy {
    fn default() -> Self {
        Self {
            max_log_bytes: DEFAULT_MAX_LOG_BYTES,
            max_interval_ms: DEFAULT_MAX_INTERVAL_MS,
        }
    }
}

impl SnapshotPolicy {
    /// Create a policy from both limits.
    pub const fn new(max_log_bytes: u64, max_interval_ms: u64) -> Self {
        Self {
            max_log_bytes,
            max_interval_ms,
        }
    }

    /// The default 64 MiB / 60 s policy.
    pub fn with_defaults() -> Self {
        Self::default()
    }

    /// Returns true when a snapshot is due.
    ///
    /// An unchanged shard is never snapshotted, no matter how much time or log
    /// volume passed. For a changed shard, the size-or-time rule applies:
    /// strict `>` for bytes and inclusive `>=` for time.
    #[must_use]
    pub fn should_snapshot(&self, log_bytes_since: u64, elapsed_ms: u64, changed: bool) -> bool {
        if !changed {
            return false;
        }
        log_bytes_since > self.max_log_bytes || elapsed_ms >= self.max_interval_ms
    }
}
