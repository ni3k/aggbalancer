//! Axum adapter for the like/unlike example.
//!
//! ```text
//! POST /likes
//! GET  /users/{user}/likes?minutes=25&post_id=...
//! GET  /healthz
//! ```
//!
//! Every failure is returned as `application/json` with an `error` field.

use std::sync::Arc;

use axum::extract::rejection::{JsonRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::Deserialize;
use serde_json::json;

use crate::service::{Action, LikeEvent, LikesError, LikesService, RecordOutcome, UserSummary};

/// Build the HTTP router.
pub fn router(service: Arc<LikesService>) -> Router {
    Router::new()
        .route("/likes", post(post_like))
        .route("/users/{user}/likes", get(get_user_likes))
        .route("/healthz", get(healthz))
        .with_state(service)
}

impl LikesService {
    /// Build a router for this service.
    pub fn router(self: &Arc<Self>) -> Router {
        router(Arc::clone(self))
    }
}

impl IntoResponse for LikesError {
    fn into_response(self) -> Response {
        let status =
            StatusCode::from_u16(self.status_code()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
        (status, Json(json!({ "error": self.to_string() }))).into_response()
    }
}

#[derive(Debug, Deserialize)]
struct PostLikeRequest {
    #[serde(default)]
    id: Option<String>,
    user_id: String,
    post_id: String,
    action: String,
    ts: i64,
}

/// `POST /likes`
async fn post_like(
    State(service): State<Arc<LikesService>>,
    payload: Result<Json<PostLikeRequest>, JsonRejection>,
) -> Result<(StatusCode, Json<serde_json::Value>), LikesError> {
    let Json(request) = payload.map_err(|rejection| {
        LikesError::InvalidInput(format!("invalid request body: {}", rejection.body_text()))
    })?;
    let action = Action::parse(&request.action)?;
    let event = LikeEvent {
        id: request.id,
        user_id: request.user_id,
        post_id: request.post_id,
        action,
        ts: request.ts,
    };
    let outcome = service.record(event).await?;
    let status = match outcome {
        RecordOutcome::Accepted => StatusCode::ACCEPTED,
        RecordOutcome::Duplicate => StatusCode::OK,
    };
    Ok((
        status,
        Json(json!({
            "status": if outcome.is_duplicate() { "duplicate" } else { "accepted" },
            "accepted": !outcome.is_duplicate(),
            "duplicate": outcome.is_duplicate(),
        })),
    ))
}

#[derive(Debug, Deserialize)]
struct UserLikesQuery {
    minutes: Option<u64>,
    post_id: Option<String>,
    /// Optional explicit `now` in epoch milliseconds, for deterministic curl
    /// and tests. The default comes from the service's injected clock.
    now: Option<i64>,
}

/// `GET /users/{user}/likes`
async fn get_user_likes(
    State(service): State<Arc<LikesService>>,
    Path(user): Path<String>,
    params: Result<Query<UserLikesQuery>, QueryRejection>,
) -> Result<Json<UserSummary>, LikesError> {
    if user.trim().is_empty() {
        return Err(LikesError::InvalidInput(
            "user path parameter must not be empty".to_owned(),
        ));
    }
    let Query(params) = params.map_err(|rejection| {
        LikesError::InvalidInput(format!("invalid query string: {}", rejection.body_text()))
    })?;

    let minutes = params.minutes.unwrap_or(25);
    if minutes == 0 {
        return Err(LikesError::InvalidInput(
            "minutes must be greater than zero".to_owned(),
        ));
    }
    let span_ms = minutes
        .checked_mul(60_000)
        .and_then(|span| i64::try_from(span).ok())
        .ok_or_else(|| LikesError::InvalidInput("minutes is too large".to_owned()))?;
    let to_ms = params.now.unwrap_or_else(|| service.now_ms());
    let from_ms = to_ms.checked_sub(span_ms).ok_or_else(|| {
        LikesError::InvalidInput("minutes moves the range before the epoch".to_owned())
    })?;

    let summary = service
        .user_summary(&user, from_ms, to_ms, params.post_id.as_deref())
        .await?;
    Ok(Json(summary))
}

/// `GET /healthz`
async fn healthz() -> Json<serde_json::Value> {
    Json(json!({ "status": "ok" }))
}
