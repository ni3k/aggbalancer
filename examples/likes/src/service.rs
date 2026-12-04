//! The like/unlike service.
//!
//! The example deliberately uses the real shard runtime rather than a mock:
//! one [`ShardManager`] owns every shard of a one-node ring, writes events to
//! the local WAL, uploads them to a local object store and executes a plan
//! compiled from SQL by `aggbalancer-sql`.
//!
//! # Event time and windows
//!
//! The stream has an explicit event-time column (`ts`). The service never
//! substitutes a wall clock for it: tests can therefore replay the same events
//! and get the same windows. The ring/lease clocks remain the manager's own
//! concern.
//!
//! The SQL view groups by `user_id`, `post_id` and `action` over five-minute
//! tumbling windows. `post_id` is included in the group key (in addition to the
//! requested `user_id` + `action`) so all read helpers can be answered from the
//! same plan; a manager executes exactly one plan.
//!
//! The read path asks the manager for windows that overlap `[from, to)` and then
//! sums `like - unlike`. Range bounds are rounded outwards to whole five-minute
//! windows because a tumbling-window aggregate cannot split a window. The
//! `all_time_*` helpers query every window without rounding.

use std::collections::{BTreeMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use aggbalancer_core::{
    AckMode, Clock, Epoch, Incarnation, Member, MemberState, NodeId, RingDocument, ShardId,
    StreamName, SystemClock, TenantId, shard_for,
};
use aggbalancer_ingest::IngestEvent;
use aggbalancer_objstore::LocalStore;
use aggbalancer_plan::{CompiledPlan, OutputRow, Value as PlanValue};
use aggbalancer_shard::{QueryError, ShardError, ShardManager, ShardManagerConfig};
use aggbalancer_sql::{Catalog, Statement};
use serde::Serialize;
use thiserror::Error;
use tokio::sync::Mutex;

/// Size of the tumbling window in milliseconds.
pub const WINDOW_MS: i64 = 5 * 60 * 1_000;

/// Name of the sink view.
pub const VIEW: &str = "likes_5m";

/// Tenant used by the example.
pub const TENANT: &str = "demo";

/// Stream used by the example.
pub const STREAM: &str = "likes";

/// Number of shards in the single-node ring.
pub const DEFAULT_SHARD_COUNT: u32 = 8;

/// Default bounded event-id deduplication window.
pub const DEFAULT_DEDUPE_CAPACITY: usize = 4_096;

/// SQL that defines the input stream and the materialized view.
pub const LIKES_SQL: &str = "\
CREATE STREAM likes (
    user_id STRING,
    post_id STRING,
    action STRING,
    ts TIMESTAMP
);

CREATE VIEW likes_5m AS
SELECT user_id, post_id, action, count(*) AS n
FROM likes
GROUP BY user_id, post_id, action, TUMBLE(ts, INTERVAL '5' MINUTE);
";

/// A typed failure from the example service.
#[derive(Debug, Error)]
pub enum LikesError {
    /// The caller supplied a malformed event, range or option.
    #[error("invalid input: {0}")]
    InvalidInput(String),

    /// `from` was after `to`.
    #[error("invalid time range: from_ms {from_ms} is after to_ms {to_ms}")]
    InvalidRange {
        /// Inclusive lower bound.
        from_ms: i64,
        /// Exclusive upper bound.
        to_ms: i64,
    },

    /// The SQL front-end rejected the example's own schema or view.
    #[error("SQL front-end: {0}")]
    Sql(#[from] aggbalancer_sql::SqlError),

    /// The local object store failed.
    #[error("object store: {0}")]
    Store(#[from] aggbalancer_core::StoreError),

    /// The shard lifecycle failed.
    #[error("shard runtime: {0}")]
    Shard(#[from] ShardError),

    /// An event payload could not be encoded.
    #[error("JSON: {0}")]
    Json(#[from] serde_json::Error),

    /// A query returned a row that does not match the compiled view.
    #[error("unexpected query row: {0}")]
    UnexpectedRow(String),
}

impl LikesError {
    /// HTTP status this error maps to.
    pub fn status_code(&self) -> u16 {
        match self {
            Self::InvalidInput(_) | Self::InvalidRange { .. } => 400,
            Self::Sql(_)
            | Self::Store(_)
            | Self::Shard(_)
            | Self::Json(_)
            | Self::UnexpectedRow(_) => 500,
        }
    }

    /// True when the caller can fix the request.
    pub fn is_client_error(&self) -> bool {
        self.status_code() == 400
    }
}

/// The two actions the example understands.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Action {
    /// A like.
    Like,
    /// An unlike (removes a like).
    Unlike,
}

impl Action {
    /// Parse the wire spelling. The match is case-sensitive so stored values
    /// are canonical.
    pub fn parse(value: &str) -> Result<Self, LikesError> {
        match value {
            "like" => Ok(Self::Like),
            "unlike" => Ok(Self::Unlike),
            other => Err(LikesError::InvalidInput(format!(
                "action must be \"like\" or \"unlike\", got {other:?}"
            ))),
        }
    }

    /// Canonical wire spelling.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Like => "like",
            Self::Unlike => "unlike",
        }
    }

    const fn is_like(self) -> bool {
        matches!(self, Self::Like)
    }
}

/// One input event.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LikeEvent {
    /// Optional idempotency key.
    pub id: Option<String>,
    /// User performing the action.
    pub user_id: String,
    /// Post receiving the action.
    pub post_id: String,
    /// Like or unlike.
    pub action: Action,
    /// Event time in milliseconds since the Unix epoch.
    pub ts: i64,
}

impl LikeEvent {
    /// Create an event without an id.
    pub fn new(
        user_id: impl Into<String>,
        post_id: impl Into<String>,
        action: Action,
        ts: i64,
    ) -> Self {
        Self {
            id: None,
            user_id: user_id.into(),
            post_id: post_id.into(),
            action,
            ts,
        }
    }

    /// Add an idempotency key.
    #[must_use]
    pub fn with_id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }

    /// Validate the user-controlled fields.
    pub fn validate(&self) -> Result<(), LikesError> {
        if self.user_id.trim().is_empty() {
            return Err(LikesError::InvalidInput(
                "user_id must not be empty".to_owned(),
            ));
        }
        if self.post_id.trim().is_empty() {
            return Err(LikesError::InvalidInput(
                "post_id must not be empty".to_owned(),
            ));
        }
        if let Some(id) = &self.id
            && id.trim().is_empty()
        {
            return Err(LikesError::InvalidInput(
                "id must not be empty when present".to_owned(),
            ));
        }
        Ok(())
    }

    fn payload(&self) -> Result<Vec<u8>, LikesError> {
        let mut object = serde_json::Map::new();
        if let Some(id) = &self.id {
            object.insert("id".to_owned(), serde_json::Value::String(id.clone()));
        }
        object.insert(
            "user_id".to_owned(),
            serde_json::Value::String(self.user_id.clone()),
        );
        object.insert(
            "post_id".to_owned(),
            serde_json::Value::String(self.post_id.clone()),
        );
        object.insert(
            "action".to_owned(),
            serde_json::Value::String(self.action.as_str().to_owned()),
        );
        object.insert("ts".to_owned(), serde_json::Value::Number(self.ts.into()));
        Ok(serde_json::to_vec(&serde_json::Value::Object(object))?)
    }
}

/// Result of recording one event.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RecordOutcome {
    /// The event was appended and applied.
    Accepted,
    /// The id had already been accepted inside the bounded dedupe window.
    Duplicate,
}

impl RecordOutcome {
    /// True for a duplicate event id.
    pub const fn is_duplicate(self) -> bool {
        matches!(self, Self::Duplicate)
    }
}

/// Counts for one filter.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize)]
pub struct LikeCounts {
    /// Number of `like` events.
    pub likes: i64,
    /// Number of `unlike` events.
    pub unlikes: i64,
    /// `likes - unlikes`.
    pub net_likes: i64,
}

impl LikeCounts {
    fn add(&mut self, action: Action, count: i64) {
        if action.is_like() {
            self.likes = self.likes.saturating_add(count);
        } else {
            self.unlikes = self.unlikes.saturating_add(count);
        }
        self.net_likes = self.likes.saturating_sub(self.unlikes);
    }
}

/// Per-post part of a user summary.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct PostBreakdown {
    /// Post id.
    pub post_id: String,
    /// Number of likes on the post.
    pub likes: i64,
    /// Number of unlikes on the post.
    pub unlikes: i64,
    /// `likes - unlikes`.
    pub net_likes: i64,
}

/// One user/post breakdown row.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct BreakdownRow {
    /// User id.
    pub user_id: String,
    /// Post id.
    pub post_id: String,
    /// Number of likes.
    pub likes: i64,
    /// Number of unlikes.
    pub unlikes: i64,
    /// `likes - unlikes`.
    pub net_likes: i64,
}

/// The answer returned by the user query helper.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct UserSummary {
    /// User queried.
    pub user_id: String,
    /// Inclusive lower bound used (before window rounding).
    pub from_ms: i64,
    /// Exclusive upper bound used (before window rounding).
    pub to_ms: i64,
    /// Optional post filter.
    pub post_id: Option<String>,
    /// Number of likes matching the filter.
    pub likes: i64,
    /// Number of unlikes matching the filter.
    pub unlikes: i64,
    /// Net likes matching the filter.
    pub net_likes: i64,
    /// Counts split by post, sorted by post id.
    pub by_post: Vec<PostBreakdown>,
}

/// Configuration for [`LikesService`].
#[derive(Clone, Debug)]
pub struct LikesConfig {
    /// Object-store root. It also holds manifests, WAL uploads and results.
    pub data_dir: PathBuf,
    /// Directory for this process incarnation's local WAL.
    pub wal_dir: PathBuf,
    /// Node id in the single-node ring.
    pub node_id: NodeId,
    /// Writer incarnation. A restarted process must use a new one.
    pub incarnation: Incarnation,
    /// Number of shards in the ring.
    pub shard_count: u32,
    /// Bounded per-service event-id deduplication capacity.
    pub dedupe_capacity: usize,
}

impl LikesConfig {
    /// Create a configuration with defaults for the node and ring.
    pub fn new(data_dir: impl Into<PathBuf>, wal_dir: impl Into<PathBuf>) -> Self {
        Self {
            data_dir: data_dir.into(),
            wal_dir: wal_dir.into(),
            node_id: NodeId("likes-node".to_owned()),
            incarnation: Incarnation(1),
            shard_count: DEFAULT_SHARD_COUNT,
            dedupe_capacity: DEFAULT_DEDUPE_CAPACITY,
        }
    }

    /// Replace the node id.
    #[must_use]
    pub fn with_node_id(mut self, node_id: impl Into<NodeId>) -> Self {
        self.node_id = node_id.into();
        self
    }

    /// Replace the writer incarnation.
    #[must_use]
    pub fn with_incarnation(mut self, incarnation: impl Into<Incarnation>) -> Self {
        self.incarnation = incarnation.into();
        self
    }

    /// Replace the ring shard count.
    #[must_use]
    pub fn with_shard_count(mut self, shard_count: u32) -> Self {
        self.shard_count = shard_count;
        self
    }

    /// Replace the dedupe capacity. Zero disables deduplication.
    #[must_use]
    pub fn with_dedupe_capacity(mut self, dedupe_capacity: usize) -> Self {
        self.dedupe_capacity = dedupe_capacity;
        self
    }
}

/// A like/unlike service backed by one real [`ShardManager`].
pub struct LikesService {
    config: LikesConfig,
    clock: Arc<dyn Clock>,
    ring: RingDocument,
    shard: ShardId,
    manager: ShardManager<LocalStore>,
    dedupe: Mutex<DedupeWindow>,
}

impl LikesService {
    /// Open the service using the host wall clock for `now_ms`.
    pub async fn open(config: LikesConfig) -> Result<Self, LikesError> {
        Self::open_with_clock(config, Arc::new(SystemClock)).await
    }

    /// Open the service with an explicit clock.
    ///
    /// Tests use [`aggbalancer_core::FakeClock`] so `GET /users/.../likes`
    /// relative ranges are deterministic. Event timestamps are always taken
    /// from the event itself, never from this clock.
    pub async fn open_with_clock(
        config: LikesConfig,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, LikesError> {
        if config.shard_count == 0 {
            return Err(LikesError::InvalidInput(
                "shard_count must be greater than zero".to_owned(),
            ));
        }
        if config.node_id.0.trim().is_empty() {
            return Err(LikesError::InvalidInput(
                "node_id must not be empty".to_owned(),
            ));
        }

        let plan = compiled_plan()?;
        let ring = single_node_ring(&config);
        let store = LocalStore::open(&config.data_dir)?;
        let manager_config = ShardManagerConfig::new(&config.wal_dir);
        let manager = ShardManager::from_compiled_plan(
            store,
            clock.clone(),
            config.node_id.clone(),
            config.incarnation,
            plan,
            manager_config,
        )?;
        manager.apply_ring(&ring).await?;

        let shard = shard_for(
            &TenantId(TENANT.to_owned()),
            &StreamName(STREAM.to_owned()),
            ring.shard_count,
        );

        Ok(Self {
            dedupe: Mutex::new(DedupeWindow::new(config.dedupe_capacity)),
            config,
            clock,
            ring,
            shard,
            manager,
        })
    }

    /// Active configuration.
    pub fn config(&self) -> &LikesConfig {
        &self.config
    }

    /// Current wall-clock milliseconds from the injected clock.
    pub fn now_ms(&self) -> i64 {
        // The example's ranges are i64 milliseconds. Clamping keeps a clock set
        // far in the future from wrapping.
        self.clock.wall_millis().min(i64::MAX as u64) as i64
    }

    /// Shard that this tenant/stream maps to.
    pub const fn shard(&self) -> ShardId {
        self.shard
    }

    /// Ring document (a single node owning all shards).
    pub const fn ring(&self) -> &RingDocument {
        &self.ring
    }

    /// Borrow the underlying manager.
    pub const fn manager(&self) -> &ShardManager<LocalStore> {
        &self.manager
    }

    /// Append one event through the manager with [`AckMode::Upload`].
    ///
    /// Ids are deduplicated by a bounded FIFO local to this service. The shard
    /// manager itself does not deduplicate direct appends; this is the same
    /// guarantee the ingest front-end provides. Without an id, delivery is
    /// at-least-once.
    pub async fn record(&self, event: LikeEvent) -> Result<RecordOutcome, LikesError> {
        event.validate()?;
        let payload = event.payload()?;

        // Held across the append so two concurrent copies of the same id cannot
        // both be accepted. Only successful appends are remembered.
        let mut dedupe = self.dedupe.lock().await;
        if let Some(id) = &event.id
            && dedupe.contains(id)
        {
            return Ok(RecordOutcome::Duplicate);
        }

        let ingest = IngestEvent::new(event.ts, event.id.clone(), payload);
        self.manager
            .append(
                &TenantId(TENANT.to_owned()),
                &StreamName(STREAM.to_owned()),
                self.shard,
                &[ingest],
                AckMode::Upload,
            )
            .await?;

        if let Some(id) = event.id {
            dedupe.remember(id);
        }
        Ok(RecordOutcome::Accepted)
    }

    /// Net likes for `user_id` in `[from_ms, to_ms)`.
    pub async fn net_likes_for_user(
        &self,
        user_id: &str,
        from_ms: i64,
        to_ms: i64,
    ) -> Result<i64, LikesError> {
        Ok(self
            .user_summary(user_id, from_ms, to_ms, None)
            .await?
            .net_likes)
    }

    /// Net likes for `user_id` over every recorded event.
    pub async fn all_time_net_likes_for_user(&self, user_id: &str) -> Result<i64, LikesError> {
        Ok(self.all_time_user_summary(user_id, None).await?.net_likes)
    }

    /// Like/unlike counts for `user_id` in `[from_ms, to_ms)`.
    pub async fn counts_for_user(
        &self,
        user_id: &str,
        from_ms: i64,
        to_ms: i64,
    ) -> Result<LikeCounts, LikesError> {
        Ok(self
            .user_summary(user_id, from_ms, to_ms, None)
            .await?
            .counts())
    }

    /// Like/unlike counts for `user_id` over every recorded event.
    pub async fn all_time_counts_for_user(&self, user_id: &str) -> Result<LikeCounts, LikesError> {
        Ok(self.all_time_user_summary(user_id, None).await?.counts())
    }

    /// Full user summary, optionally restricted to one post.
    pub async fn user_summary(
        &self,
        user_id: &str,
        from_ms: i64,
        to_ms: i64,
        post_id: Option<&str>,
    ) -> Result<UserSummary, LikesError> {
        self.user_summary_inner(user_id, from_ms, to_ms, post_id, true)
            .await
    }

    /// Full user summary over every recorded event.
    pub async fn all_time_user_summary(
        &self,
        user_id: &str,
        post_id: Option<&str>,
    ) -> Result<UserSummary, LikesError> {
        self.user_summary_inner(user_id, i64::MIN, i64::MAX, post_id, false)
            .await
    }

    async fn user_summary_inner(
        &self,
        user_id: &str,
        from_ms: i64,
        to_ms: i64,
        post_id: Option<&str>,
        align: bool,
    ) -> Result<UserSummary, LikesError> {
        if user_id.trim().is_empty() {
            return Err(LikesError::InvalidInput(
                "user_id must not be empty".to_owned(),
            ));
        }
        if let Some(post_id) = post_id
            && post_id.trim().is_empty()
        {
            return Err(LikesError::InvalidInput(
                "post_id must not be empty when present".to_owned(),
            ));
        }
        let rows = self.rows_for(from_ms, to_ms, align).await?;
        let mut total = LikeCounts::default();
        let mut by_post: BTreeMap<String, LikeCounts> = BTreeMap::new();
        for row in rows {
            if row.user_id != user_id {
                continue;
            }
            if let Some(filter) = post_id
                && row.post_id != filter
            {
                continue;
            }
            total.add(row.action, row.count);
            by_post
                .entry(row.post_id)
                .or_default()
                .add(row.action, row.count);
        }
        Ok(UserSummary {
            user_id: user_id.to_owned(),
            from_ms,
            to_ms,
            post_id: post_id.map(str::to_owned),
            likes: total.likes,
            unlikes: total.unlikes,
            net_likes: total.net_likes,
            by_post: by_post
                .into_iter()
                .map(|(post_id, counts)| PostBreakdown {
                    post_id,
                    likes: counts.likes,
                    unlikes: counts.unlikes,
                    net_likes: counts.net_likes,
                })
                .collect(),
        })
    }

    /// Net likes for one post in `[from_ms, to_ms)`.
    pub async fn net_likes_for_post(
        &self,
        post_id: &str,
        from_ms: i64,
        to_ms: i64,
    ) -> Result<i64, LikesError> {
        Ok(self
            .counts_for_post(post_id, from_ms, to_ms)
            .await?
            .net_likes)
    }

    /// Like/unlike counts for one post in `[from_ms, to_ms)`.
    pub async fn counts_for_post(
        &self,
        post_id: &str,
        from_ms: i64,
        to_ms: i64,
    ) -> Result<LikeCounts, LikesError> {
        if post_id.trim().is_empty() {
            return Err(LikesError::InvalidInput(
                "post_id must not be empty".to_owned(),
            ));
        }
        Ok(self
            .breakdown_inner(from_ms, to_ms, true)
            .await?
            .into_iter()
            .filter(|row| row.post_id == post_id)
            .fold(LikeCounts::default(), |mut total, row| {
                if row.likes > 0 {
                    total.likes = total.likes.saturating_add(row.likes);
                }
                if row.unlikes > 0 {
                    total.unlikes = total.unlikes.saturating_add(row.unlikes);
                }
                total.net_likes = total.likes.saturating_sub(total.unlikes);
                total
            }))
    }

    /// Like/unlike counts for one post over every recorded event.
    pub async fn all_time_counts_for_post(&self, post_id: &str) -> Result<LikeCounts, LikesError> {
        if post_id.trim().is_empty() {
            return Err(LikesError::InvalidInput(
                "post_id must not be empty".to_owned(),
            ));
        }
        Ok(self
            .breakdown_inner(i64::MIN, i64::MAX, false)
            .await?
            .into_iter()
            .filter(|row| row.post_id == post_id)
            .fold(LikeCounts::default(), |mut total, row| {
                if row.likes > 0 {
                    total.likes = total.likes.saturating_add(row.likes);
                }
                if row.unlikes > 0 {
                    total.unlikes = total.unlikes.saturating_add(row.unlikes);
                }
                total.net_likes = total.likes.saturating_sub(total.unlikes);
                total
            }))
    }

    /// User/post breakdown in `[from_ms, to_ms)`.
    pub async fn breakdown(
        &self,
        from_ms: i64,
        to_ms: i64,
    ) -> Result<Vec<BreakdownRow>, LikesError> {
        self.breakdown_inner(from_ms, to_ms, true).await
    }

    /// User/post breakdown over every recorded event.
    pub async fn all_time_breakdown(&self) -> Result<Vec<BreakdownRow>, LikesError> {
        self.breakdown_inner(i64::MIN, i64::MAX, false).await
    }

    async fn breakdown_inner(
        &self,
        from_ms: i64,
        to_ms: i64,
        align: bool,
    ) -> Result<Vec<BreakdownRow>, LikesError> {
        let rows = self.rows_for(from_ms, to_ms, align).await?;
        let mut groups: BTreeMap<(String, String), LikeCounts> = BTreeMap::new();
        for row in rows {
            groups
                .entry((row.user_id, row.post_id))
                .or_default()
                .add(row.action, row.count);
        }
        Ok(groups
            .into_iter()
            .map(|((user_id, post_id), counts)| BreakdownRow {
                user_id,
                post_id,
                likes: counts.likes,
                unlikes: counts.unlikes,
                net_likes: counts.net_likes,
            })
            .collect())
    }

    async fn rows_for(
        &self,
        from_ms: i64,
        to_ms: i64,
        align: bool,
    ) -> Result<Vec<RowRecord>, LikesError> {
        if from_ms > to_ms {
            return Err(LikesError::InvalidRange { from_ms, to_ms });
        }
        if from_ms == to_ms {
            return Ok(Vec::new());
        }
        let (from, to) = if align {
            align_range(from_ms, to_ms)
        } else {
            (from_ms, to_ms)
        };
        if from >= to {
            return Ok(Vec::new());
        }
        let rows = match self.manager.query(VIEW, self.shard, from, to).await {
            Ok(rows) => rows,
            Err(ShardError::Query(QueryError::NotFound(_))) => Vec::new(),
            Err(error) => return Err(error.into()),
        };
        rows.iter().map(row_record).collect()
    }
}

impl UserSummary {
    /// Return the summary counts in the shared [`LikeCounts`] shape.
    pub const fn counts(&self) -> LikeCounts {
        LikeCounts {
            likes: self.likes,
            unlikes: self.unlikes,
            net_likes: self.net_likes,
        }
    }
}

#[derive(Clone, Debug)]
struct RowRecord {
    user_id: String,
    post_id: String,
    action: Action,
    count: i64,
}

fn row_record(row: &OutputRow) -> Result<RowRecord, LikesError> {
    let user_id = string_value(row, "user_id")?;
    let post_id = string_value(row, "post_id")?;
    let action = Action::parse(&string_value(row, "action")?)
        .map_err(|_| LikesError::UnexpectedRow("action column is not like/unlike".to_owned()))?;
    let count = match row.get("n") {
        Some(PlanValue::Int(value)) => *value,
        Some(other) => {
            return Err(LikesError::UnexpectedRow(format!(
                "count column has type {}, expected int",
                other.type_name()
            )));
        }
        None => {
            return Err(LikesError::UnexpectedRow(
                "row has no count column `n`".to_owned(),
            ));
        }
    };
    Ok(RowRecord {
        user_id,
        post_id,
        action,
        count,
    })
}

fn string_value(row: &OutputRow, name: &str) -> Result<String, LikesError> {
    match row.get(name) {
        Some(PlanValue::Str(value)) => Ok(value.clone()),
        Some(other) => Err(LikesError::UnexpectedRow(format!(
            "column `{name}` has type {}, expected string",
            other.type_name()
        ))),
        None => Err(LikesError::UnexpectedRow(format!(
            "row has no column `{name}`"
        ))),
    }
}

/// Round `[from, to)` outwards to whole tumbling windows.
fn align_range(from_ms: i64, to_ms: i64) -> (i64, i64) {
    let from = floor_window(from_ms);
    let floor_to = floor_window(to_ms);
    let to = if floor_to == to_ms {
        to_ms
    } else {
        floor_to.saturating_add(WINDOW_MS)
    };
    (from, to)
}

fn floor_window(ts: i64) -> i64 {
    ts.div_euclid(WINDOW_MS).saturating_mul(WINDOW_MS)
}

fn compiled_plan() -> Result<CompiledPlan, LikesError> {
    let statements = aggbalancer_sql::parse(LIKES_SQL)?;
    let catalog = Catalog::from_statements(&statements);
    let view = statements
        .iter()
        .find_map(|statement| match statement {
            Statement::CreateView(view) if view.name == VIEW => Some(view),
            _ => None,
        })
        .ok_or_else(|| {
            LikesError::InvalidInput(format!("example SQL does not define view {VIEW:?}"))
        })?;
    Ok(aggbalancer_sql::compile_view(view, &catalog)?)
}

fn single_node_ring(config: &LikesConfig) -> RingDocument {
    let mut ring = RingDocument::new(config.shard_count);
    ring.version = Epoch(1);
    ring.members = vec![Member {
        id: config.node_id.clone(),
        address: "127.0.0.1:0".to_owned(),
        weight: 1.0,
        state: MemberState::Active,
        incarnation: config.incarnation,
    }];
    ring
}

#[derive(Debug)]
struct DedupeWindow {
    capacity: usize,
    order: VecDeque<String>,
    seen: HashSet<String>,
}

impl DedupeWindow {
    fn new(capacity: usize) -> Self {
        Self {
            capacity,
            order: VecDeque::new(),
            seen: HashSet::new(),
        }
    }

    fn contains(&self, id: &str) -> bool {
        self.capacity > 0 && self.seen.contains(id)
    }

    fn remember(&mut self, id: String) {
        if self.capacity == 0 || !self.seen.insert(id.clone()) {
            return;
        }
        self.order.push_back(id);
        while self.order.len() > self.capacity {
            if let Some(evicted) = self.order.pop_front() {
                self.seen.remove(&evicted);
            }
        }
    }
}

/// A convenience helper for the common test path.
pub fn open_local(
    data_dir: impl AsRef<Path>,
    wal_dir: impl AsRef<Path>,
    clock: Arc<dyn Clock>,
    incarnation: u64,
) -> impl std::future::Future<Output = Result<LikesService, LikesError>> {
    let config = LikesConfig::new(data_dir.as_ref(), wal_dir.as_ref())
        .with_incarnation(Incarnation(incarnation));
    LikesService::open_with_clock(config, clock)
}
