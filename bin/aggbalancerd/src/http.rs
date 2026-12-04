//! HTTP surface: ingest, query, metrics and health.
//!
//! The ingest route is mounted from [`aggbalancer_ingest::router`] with the
//! shard manager as its sink. Query validation returns JSON errors for the
//! 400/404 cases; other failures are also JSON.

use std::sync::Arc;

use aggbalancer_core::{NodeId, StreamName, TenantId, shard_for};
use aggbalancer_ingest::{Ingestor, ReqwestForwarder, SharedRing};
use aggbalancer_metrics::Metrics;
use aggbalancer_plan::Value as PlanValue;
use aggbalancer_shard::{QueryError, ShardError, ShardManager};
use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::{Map, Value as JsonValue, json};

use crate::balancer::BalancerMetrics;
use crate::ingest_metrics::IngestMetricsObserver;
use crate::store::SharedStore;

/// State shared by the query handler and the ingest sink.
#[derive(Clone)]
pub(crate) struct HttpState {
    node: NodeId,
    view: String,
    ring: SharedRing,
    manager: Arc<ShardManager<SharedStore>>,
    metrics: Metrics,
    balancer_metrics: BalancerMetrics,
}

impl HttpState {
    pub(crate) fn new(
        node: NodeId,
        view: String,
        ring: SharedRing,
        manager: Arc<ShardManager<SharedStore>>,
        metrics: Metrics,
        balancer_metrics: BalancerMetrics,
    ) -> Self {
        Self {
            node,
            view,
            ring,
            manager,
            metrics,
            balancer_metrics,
        }
    }
}

/// Build the complete node router.
pub(crate) fn router(state: HttpState) -> Router {
    let ingestor = Arc::new(
        Ingestor::new(
            state.node.clone(),
            state.ring.clone(),
            Arc::clone(&state.manager),
            ReqwestForwarder::new(),
        )
        .with_observer(Arc::new(IngestMetricsObserver::new(state.metrics.clone()))),
    );

    let ingest = aggbalancer_ingest::router(ingestor);
    let local = Router::new()
        .route("/metrics", get(metrics_handler))
        .route("/query/{view}", get(query_handler))
        .with_state(state);

    Router::new()
        .merge(ingest)
        .merge(local)
        .route("/healthz", get(healthz))
}

async fn metrics_handler(State(state): State<HttpState>) -> impl IntoResponse {
    let mut text = state.metrics.render();
    text.push_str(&state.balancer_metrics.render());
    (
        [(header::CONTENT_TYPE, aggbalancer_metrics::CONTENT_TYPE)],
        text,
    )
}

async fn healthz() -> impl IntoResponse {
    (StatusCode::OK, Json(json!({ "status": "ok" })))
}

#[derive(Debug, Default, Deserialize)]
struct QueryParams {
    tenant: Option<String>,
    stream: Option<String>,
    from: Option<String>,
    to: Option<String>,
}

struct QueryRequest {
    tenant: TenantId,
    stream: StreamName,
    from_ms: i64,
    to_ms: i64,
}

async fn query_handler(
    State(state): State<HttpState>,
    Path(view): Path<String>,
    Query(params): Query<QueryParams>,
) -> Response {
    let request = match parse_request(&state.view, &view, params) {
        Ok(request) => request,
        Err(response) => return response,
    };

    let ring = state.ring.get();
    if ring.shard_count == 0 {
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, "ring has zero shards");
    }
    let shard = shard_for(&request.tenant, &request.stream, ring.shard_count);

    match state
        .manager
        .query(&view, shard, request.from_ms, request.to_ms)
        .await
    {
        Ok(rows) => {
            let rows: Vec<JsonValue> = rows.iter().map(row_json).collect();
            (
                StatusCode::OK,
                Json(json!({
                    "view": view,
                    "shard": shard,
                    "rows": rows,
                })),
            )
                .into_response()
        }
        Err(error) => map_shard_error(error),
    }
}

fn parse_request(
    default_view: &str,
    view: &str,
    params: QueryParams,
) -> Result<QueryRequest, Response> {
    if view.is_empty() || view.contains('/') {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            format!("invalid view {view:?}"),
        ));
    }
    if view != default_view {
        return Err(json_error(
            StatusCode::NOT_FOUND,
            format!("unknown view {view:?}; this node exposes {default_view:?}"),
        ));
    }

    let tenant = required(params.tenant, "tenant")?;
    let stream = required(params.stream, "stream")?;
    if tenant.contains('/') || stream.contains('/') {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            "`tenant` and `stream` must not contain '/'",
        ));
    }

    let from_ms = parse_millis(params.from, "from")?;
    let to_ms = parse_millis(params.to, "to")?;
    if from_ms > to_ms {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            format!("`from` ({from_ms}) must not be after `to` ({to_ms})"),
        ));
    }

    Ok(QueryRequest {
        tenant: TenantId::from(tenant),
        stream: StreamName::from(stream),
        from_ms,
        to_ms,
    })
}

fn required(value: Option<String>, field: &str) -> Result<String, Response> {
    match value {
        Some(value) if !value.trim().is_empty() => Ok(value.trim().to_owned()),
        _ => Err(json_error(
            StatusCode::BAD_REQUEST,
            format!("missing or empty `{field}` query parameter"),
        )),
    }
}

fn parse_millis(value: Option<String>, field: &str) -> Result<i64, Response> {
    let Some(value) = value else {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            format!("missing `{field}` query parameter"),
        ));
    };
    let value = value.trim();
    if value.is_empty() {
        return Err(json_error(
            StatusCode::BAD_REQUEST,
            format!("`{field}` must not be empty"),
        ));
    }
    value.parse::<i64>().map_err(|_| {
        json_error(
            StatusCode::BAD_REQUEST,
            format!("`{field}` must be integer milliseconds since the Unix epoch"),
        )
    })
}

fn map_shard_error(error: ShardError) -> Response {
    let message = error.to_string();
    let status = match &error {
        ShardError::Query(QueryError::NotFound(_)) | ShardError::NotOwner { .. } => {
            StatusCode::NOT_FOUND
        }
        ShardError::Query(QueryError::InvalidRange { .. }) => StatusCode::BAD_REQUEST,
        ShardError::Query(QueryError::Store(_)) | ShardError::Store(_) => {
            StatusCode::SERVICE_UNAVAILABLE
        }
        ShardError::NotServing { .. } => StatusCode::SERVICE_UNAVAILABLE,
        _ => StatusCode::INTERNAL_SERVER_ERROR,
    };
    json_error(status, message)
}

fn row_json(row: &aggbalancer_plan::OutputRow) -> JsonValue {
    let mut values = Map::new();
    for (name, value) in &row.values {
        values.insert(name.clone(), value_json(value));
    }
    let group: Vec<JsonValue> = row.group.iter().map(value_json).collect();
    json!({
        "window_start": row.window_start,
        "window_end": row.window_end,
        "group": group,
        "values": values,
    })
}

fn value_json(value: &PlanValue) -> JsonValue {
    match value {
        PlanValue::Null => JsonValue::Null,
        PlanValue::Bool(value) => JsonValue::Bool(*value),
        PlanValue::Int(value) => json!(*value),
        PlanValue::Float(value) => serde_json::Number::from_f64(*value)
            .map(JsonValue::Number)
            .unwrap_or_else(|| JsonValue::String(value.to_string())),
        PlanValue::Str(value) => JsonValue::String(value.clone()),
        PlanValue::Timestamp(value) => json!(*value),
    }
}

fn json_error(status: StatusCode, message: impl Into<String>) -> Response {
    (status, Json(json!({ "error": message.into() }))).into_response()
}
