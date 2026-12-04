//! Query service that merges closed result objects with open engine state.
//!
//! The read path in the architecture is:
//!
//! 1. list `results/<view>/<shard>/` for windows in `[from, to)`;
//! 2. read each closed-window object;
//! 3. merge the closed rows with the rows currently open in the engine.
//!
//! Closed results are authoritative. If any closed result exists for a window,
//! open rows for that window are ignored completely; open rows only fill
//! windows that have not been closed yet. Within the merged output, rows are
//! deduplicated by `(window_start, group)` and sorted by that same key.
//!
//! An empty result set (unknown view/tenant or no rows in the requested range)
//! is reported as [`QueryError::NotFound`], not as an empty vector.

use std::collections::{BTreeMap, BTreeSet};

use aggbalancer_core::{ObjectStore, ShardId, StoreError};
use aggbalancer_plan::{Engine, OutputRow, PlanError, Value};
use thiserror::Error;

use crate::results::{RESULTS_PREFIX, ResultError, decode_window_body, parse_result_key};

/// Typed failures from the query path.
#[derive(Debug, Error)]
pub enum QueryError {
    /// The underlying object store failed.
    #[error("object store: {0}")]
    Store(#[from] StoreError),

    /// A result object could not be decoded.
    #[error("result: {0}")]
    Result(#[from] ResultError),

    /// The engine could not materialize its open windows.
    #[error("plan: {0}")]
    Plan(#[from] PlanError),

    /// No rows exist for the requested view/shard/range.
    #[error("not found: {0}")]
    NotFound(String),

    /// A listed result object disappeared before it could be read.
    #[error("result object disappeared: {0}")]
    MissingResult(String),

    /// The requested range is invalid.
    #[error("invalid query range: from_ms {from_ms} is after to_ms {to_ms}")]
    InvalidRange {
        /// Inclusive lower bound.
        from_ms: i64,
        /// Exclusive upper bound.
        to_ms: i64,
    },
}

/// Query service for one shard.
///
/// The service owns the store handle (cheap to clone for an in-memory store).
/// The `shard` passed to [`QueryService::query`] is the authoritative one for
/// that call; the construction-time shard is a convenient default used by
/// [`QueryService::query_engine`].
#[derive(Clone, Debug)]
pub struct QueryService<S> {
    store: S,
    shard: ShardId,
}

impl<S> QueryService<S> {
    /// Create a service over a store for a shard.
    pub const fn new(store: S, shard: ShardId) -> Self {
        Self { store, shard }
    }

    /// Default shard for this service.
    pub const fn shard(&self) -> ShardId {
        self.shard
    }

    /// Borrow the underlying store.
    pub const fn store(&self) -> &S {
        &self.store
    }

    /// Consume the service and return the store.
    pub fn into_store(self) -> S {
        self.store
    }
}

impl<S: ObjectStore> QueryService<S> {
    /// Query closed results in `[from_ms, to_ms)` and merge supplied open rows.
    ///
    /// `shard` selects the result prefix. `open_rows` is usually
    /// [`Engine::open_rows`] for the same view.
    pub async fn query(
        &self,
        view: &str,
        shard: ShardId,
        from_ms: i64,
        to_ms: i64,
        open_rows: &[OutputRow],
    ) -> Result<Vec<OutputRow>, QueryError> {
        query_impl(&self.store, view, shard, from_ms, to_ms, open_rows).await
    }

    /// Convenience wrapper that materializes open rows with [`Engine::open_rows`].
    pub async fn query_engine(
        &self,
        view: &str,
        shard: ShardId,
        from_ms: i64,
        to_ms: i64,
        engine: &Engine,
    ) -> Result<Vec<OutputRow>, QueryError> {
        let open_rows = engine.open_rows()?;
        self.query(view, shard, from_ms, to_ms, &open_rows).await
    }

    /// Query using the shard passed to [`QueryService::new`].
    pub async fn query_default_shard(
        &self,
        view: &str,
        from_ms: i64,
        to_ms: i64,
        open_rows: &[OutputRow],
    ) -> Result<Vec<OutputRow>, QueryError> {
        self.query(view, self.shard, from_ms, to_ms, open_rows)
            .await
    }
}

fn validate_view(view: &str) -> Result<(), QueryError> {
    if view.is_empty() || view.contains('/') {
        return Err(QueryError::NotFound(format!(
            "unknown view or tenant {view:?}"
        )));
    }
    Ok(())
}

/// Free-function form of [`QueryService::query`] for a borrowed store.
pub async fn query<S: ObjectStore + ?Sized>(
    store: &S,
    view: &str,
    shard: ShardId,
    from_ms: i64,
    to_ms: i64,
    open_rows: &[OutputRow],
) -> Result<Vec<OutputRow>, QueryError> {
    query_impl(store, view, shard, from_ms, to_ms, open_rows).await
}

/// Free-function form of [`QueryService::query_engine`] for a borrowed store.
pub async fn query_engine<S: ObjectStore + ?Sized>(
    store: &S,
    view: &str,
    shard: ShardId,
    from_ms: i64,
    to_ms: i64,
    engine: &Engine,
) -> Result<Vec<OutputRow>, QueryError> {
    let open_rows = engine.open_rows()?;
    query_impl(store, view, shard, from_ms, to_ms, &open_rows).await
}

/// Shared implementation so the free functions can accept a borrowed store.
async fn query_impl<S: ObjectStore + ?Sized>(
    store: &S,
    view: &str,
    shard: ShardId,
    from_ms: i64,
    to_ms: i64,
    open_rows: &[OutputRow],
) -> Result<Vec<OutputRow>, QueryError> {
    if from_ms > to_ms {
        return Err(QueryError::InvalidRange { from_ms, to_ms });
    }
    validate_view(view)?;

    let prefix = format!("{RESULTS_PREFIX}{view}/{shard}/");
    let mut objects = store.list(&prefix).await?;
    objects.sort_by(|left, right| left.key.cmp(&right.key));

    let mut merged: BTreeMap<(i64, Vec<Value>), OutputRow> = BTreeMap::new();
    let mut closed_windows = BTreeSet::new();

    for object in objects {
        let Some(parsed) = parse_result_key(&object.key) else {
            return Err(QueryError::Result(ResultError::InvalidKey(
                object.key.clone(),
            )));
        };
        if parsed.view != view || parsed.shard != shard {
            return Err(QueryError::Result(ResultError::InvalidKey(format!(
                "{} does not belong to view {view:?} shard {shard}",
                object.key
            ))));
        }
        let window_start = parsed.window_start;
        if window_start < from_ms || window_start >= to_ms {
            continue;
        }

        let Some(stored) = store.get(&object.key).await? else {
            return Err(QueryError::MissingResult(object.key));
        };
        let rows = decode_window_body(&object.key, &stored.data)?;
        for row in rows {
            let Some(row_window) = row.window_start else {
                return Err(QueryError::Result(ResultError::BadSchema {
                    key: object.key.clone(),
                    message: "closed result row has no window start".to_owned(),
                }));
            };
            if row_window < from_ms || row_window >= to_ms {
                continue;
            }
            closed_windows.insert(row_window);
            merged.insert((row_window, row.group.clone()), row);
        }
    }

    for row in open_rows {
        if row.view != view {
            continue;
        }
        let Some(window_start) = row.window_start else {
            continue;
        };
        if window_start < from_ms || window_start >= to_ms {
            continue;
        }
        if closed_windows.contains(&window_start) {
            continue;
        }
        merged
            .entry((window_start, row.group.clone()))
            .or_insert_with(|| row.clone());
    }

    if merged.is_empty() {
        return Err(QueryError::NotFound(format!(
            "no result rows for view {view:?} on shard {shard} in [{from_ms}, {to_ms})"
        )));
    }
    Ok(merged.into_values().collect())
}
