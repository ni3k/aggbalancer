//! The thin axum adapter.
//!
//! Only extraction and response formatting happen here. Every write-path
//! decision is in [`crate::Ingestor`].

use std::sync::Arc;

use aggbalancer_core::{StreamName, TenantId};
use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path, State};
use axum::http::{
    HeaderMap, HeaderValue, StatusCode,
    header::{CONTENT_TYPE, RETRY_AFTER},
};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use serde_json::json;

use crate::error::IngestError;
use crate::ingest::{IngestOutcome, Ingestor};
use crate::sink::Forwarded;

/// Marker added to a request that has already been forwarded once.
///
/// A node that receives a marked request for a shard it does not own returns a
/// retryable 421 instead of forwarding it again.
pub const FORWARDED_HEADER: &str = "x-aggbalancer-forwarded";

/// Build the ingest router.
///
/// The route is `POST /ingest/{tenant}/{stream}`. The body limit is one byte
/// above [`IngestConfig::max_batch_bytes`](crate::IngestConfig::max_batch_bytes)
/// so the handler can return its structured 413 for a body exactly at the
/// boundary; larger bodies are rejected by axum's body limit.
pub fn router(state: impl Into<Arc<Ingestor>>) -> Router {
    let ingestor = state.into();
    let limit = ingestor.config().max_batch_bytes.saturating_add(1);
    Router::new()
        .route("/ingest/{tenant}/{stream}", post(ingest_handler))
        .layer(DefaultBodyLimit::max(limit))
        .with_state(ingestor)
}

/// Handle one ingest request.
pub async fn ingest_handler(
    State(ingestor): State<Arc<Ingestor>>,
    Path((tenant, stream)): Path<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let forwarded = headers.contains_key(FORWARDED_HEADER);
    let tenant = TenantId(tenant);
    let stream = StreamName(stream);

    match ingestor.ingest(&tenant, &stream, &body, forwarded).await {
        Ok(IngestOutcome::Local {
            accepted,
            duplicate,
            ack_mode,
        }) => local_response(accepted, duplicate, ack_mode),
        Ok(IngestOutcome::Forwarded(forwarded)) => forwarded_response(forwarded),
        Err(error) => error_response(error),
    }
}

fn local_response(accepted: u64, duplicate: u64, ack_mode: aggbalancer_core::AckMode) -> Response {
    let payload = json!({
        "accepted": accepted,
        "duplicate": duplicate,
        "ack": ack_mode,
    });
    (StatusCode::ACCEPTED, Json(payload)).into_response()
}

fn forwarded_response(forwarded: Forwarded) -> Response {
    let Forwarded {
        status,
        accepted,
        duplicate,
        body,
    } = forwarded;
    let status = StatusCode::from_u16(status).unwrap_or(StatusCode::BAD_GATEWAY);
    let body = if body.is_empty() {
        serde_json::to_vec(&json!({
            "accepted": accepted,
            "duplicate": duplicate,
        }))
        .unwrap_or_else(|_| b"{}".to_vec())
    } else {
        body
    };

    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    response
}

fn error_response(error: IngestError) -> Response {
    let status =
        StatusCode::from_u16(error.status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let retry_after = error.retry_after_secs();
    let mut payload = json!({ "error": error.to_string() });
    if let IngestError::MalformedEvent {
        line, byte_offset, ..
    } = &error
    {
        payload["line"] = json!(line);
        payload["byte_offset"] = json!(byte_offset);
    }

    let body =
        serde_json::to_vec(&payload).unwrap_or_else(|_| b"{\"error\":\"ingest failed\"}".to_vec());
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    if let Some(seconds) = retry_after
        && let Ok(value) = HeaderValue::from_str(&seconds.to_string())
    {
        headers.insert(RETRY_AFTER, value);
    }
    response
}
