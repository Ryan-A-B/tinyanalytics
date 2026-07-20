use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::{Json, Router};
use tower_http::cors::{AllowHeaders, AllowOrigin, CorsLayer};

use crate::auth::{authorize, decode_token, AccessScope};
use crate::models::{AccessTokenQuery, AppState, KeepAliveResponse, SessionCreateResponse};
use crate::parser::validate_event;
use crate::session::{CreateSessionError, RouteError};
use crate::storage::now_utc_millis;

const MAX_INGEST_BODY_BYTES: usize = 1024;

pub(crate) fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/sessions", post(handle_create_session).options(handle_options))
        .route(
            "/sessions/:session_id/events",
            post(handle_events).options(handle_options),
        )
        .route(
            "/sessions/:session_id/ping",
            post(handle_ping).options(handle_options),
        )
        .layer(DefaultBodyLimit::max(MAX_INGEST_BODY_BYTES))
        .layer(
            CorsLayer::new()
                .allow_origin(AllowOrigin::mirror_request())
                .allow_methods([Method::POST, Method::OPTIONS])
                .allow_headers(AllowHeaders::mirror_request())
                .allow_credentials(true),
        )
        .with_state(state)
}

async fn handle_create_session(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<AccessTokenQuery>,
) -> Response {
    if let Err(response) = authorize_request(
        &state,
        &headers,
        query.access_token.as_deref(),
        AccessScope::Write,
    ) {
        return response;
    }

    match state.sessions.create_session(now_utc_millis()) {
        Ok(output) => Json(SessionCreateResponse {
            session_id: output.session_id,
            expires_at_millis: output.expires_at_millis,
            ttl_seconds: output.ttl_seconds,
            heartbeat_interval_seconds: output.heartbeat_interval_seconds,
        })
        .into_response(),
        Err(CreateSessionError::Capacity) => {
            (StatusCode::TOO_MANY_REQUESTS, "session capacity reached").into_response()
        }
        Err(CreateSessionError::Unavailable) => {
            (StatusCode::SERVICE_UNAVAILABLE, "ingress is shutting down").into_response()
        }
        Err(CreateSessionError::IdGeneration) => {
            (StatusCode::INTERNAL_SERVER_ERROR, "failed generating session id").into_response()
        }
        Err(CreateSessionError::Storage(error)) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("failed creating session journal: {error}"),
        )
            .into_response(),
    }
}

async fn handle_events(
    State(state): State<AppState>,
    Path(session_id): Path<u64>,
    headers: HeaderMap,
    Query(query): Query<AccessTokenQuery>,
    body: Bytes,
) -> Response {
    if let Err(response) = authorize_request(
        &state,
        &headers,
        query.access_token.as_deref(),
        AccessScope::Write,
    ) {
        return response;
    }

    if let Err(error) = validate_event(&body) {
        return (StatusCode::BAD_REQUEST, error).into_response();
    }

    match state.sessions.ingest_event(session_id, body).await {
        Ok(()) => StatusCode::ACCEPTED.into_response(),
        Err(error) => route_error_response(error, "ingest failed"),
    }
}

async fn handle_ping(
    State(state): State<AppState>,
    Path(session_id): Path<u64>,
    headers: HeaderMap,
    Query(query): Query<AccessTokenQuery>,
) -> Response {
    if let Err(response) = authorize_request(
        &state,
        &headers,
        query.access_token.as_deref(),
        AccessScope::Write,
    ) {
        return response;
    }

    match state.sessions.keep_alive(session_id).await {
        Ok(output) => Json(KeepAliveResponse {
            session_id: output.session_id,
            expires_at_millis: output.expires_at_millis,
        })
        .into_response(),
        Err(error) => route_error_response(error, "ping failed"),
    }
}

fn route_error_response(error: RouteError, context: &str) -> Response {
    match error {
        RouteError::NotFound => (StatusCode::GONE, "session not found or closed").into_response(),
        RouteError::Full => (StatusCode::TOO_MANY_REQUESTS, "session channel is full").into_response(),
        RouteError::Failed(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("{context}: {error}"),
        )
            .into_response(),
    }
}

fn authorize_request(
    state: &AppState,
    headers: &HeaderMap,
    query_token: Option<&str>,
    required_scope: AccessScope,
) -> Result<(), Response> {
    let token = extract_access_token(headers, query_token)
        .ok_or_else(|| (StatusCode::UNAUTHORIZED, "access token required").into_response())?;
    let claims = decode_token(&state.auth_config, &token)
        .map_err(|_| (StatusCode::UNAUTHORIZED, "invalid access token").into_response())?;
    authorize(&claims, required_scope)
        .map_err(|error| (StatusCode::FORBIDDEN, error).into_response())
}

fn extract_access_token(headers: &HeaderMap, query_token: Option<&str>) -> Option<String> {
    if let Some(value) = query_token {
        if !value.is_empty() {
            return Some(value.to_string());
        }
    }
    headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .filter(|value| !value.is_empty())
        .map(ToString::to_string)
}

async fn handle_options() -> impl IntoResponse {
    StatusCode::NO_CONTENT
}
