use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode};
use axum::middleware;
use axum::response::{IntoResponse, Response};
use axum::routing::post;
use axum::Router;
use tower_http::cors::{AllowHeaders, AllowOrigin, CorsLayer};

use crate::auth::{authorize, decode_token, AccessScope};
use crate::id::Id128;
use crate::models::{AccessTokenQuery, AppState, IngressError};
use crate::parser::{validate_create_event, validate_event};
use crate::storage::now_utc_millis;

pub(crate) fn build_router(state: AppState) -> Router {
    let body_limit = state.max_event_body_bytes;
    Router::new()
        .route("/sessions", post(handle_create_session).options(handle_options))
        .route("/sessions/:session_id/events", post(handle_events).options(handle_options))
        .route("/sessions/:session_id/ping", post(handle_ping).options(handle_options))
        .layer(DefaultBodyLimit::max(body_limit))
        .layer(
            CorsLayer::new()
                .allow_origin(AllowOrigin::mirror_request())
                .allow_methods([Method::POST, Method::OPTIONS])
                .allow_headers(AllowHeaders::mirror_request())
                .allow_credentials(true),
        )
        .layer(middleware::map_response(add_no_store))
        .with_state(state)
}

async fn handle_create_session(
    State(state): State<AppState>, headers: HeaderMap,
    Query(query): Query<AccessTokenQuery>, body: Bytes,
) -> Response {
    if let Err(response) = authorize_request(&state, &headers, query.access_token.as_deref()) { return response; }
    let received_at = now_utc_millis();
    let (create, event) = match validate_create_event(body, received_at, state.max_clock_skew) {
        Ok(value) => value,
        Err(error) => return (StatusCode::BAD_REQUEST, error).into_response(),
    };
    let _client_timestamp_was_validated = create.event_time_millis;
    match state.supervisor.create_session(create.session_id, create.client_id, received_at, event).await {
        Ok(()) => StatusCode::CREATED.into_response(),
        Err(error) => ingress_error_response(error),
    }
}

async fn handle_events(
    State(state): State<AppState>, Path(session_id): Path<String>, headers: HeaderMap,
    Query(query): Query<AccessTokenQuery>, body: Bytes,
) -> Response {
    if let Err(response) = authorize_request(&state, &headers, query.access_token.as_deref()) { return response; }
    let session_id = match parse_session_id(&session_id) { Ok(value) => value, Err(response) => return response };
    let event = match validate_event(body, now_utc_millis(), state.max_clock_skew) {
        Ok(value) => value,
        Err(error) => return (StatusCode::BAD_REQUEST, error).into_response(),
    };
    match state.supervisor.event(session_id, event).await {
        Ok(()) => StatusCode::ACCEPTED.into_response(),
        Err(error) => ingress_error_response(error),
    }
}

async fn handle_ping(
    State(state): State<AppState>, Path(session_id): Path<String>, headers: HeaderMap,
    Query(query): Query<AccessTokenQuery>, body: Bytes,
) -> Response {
    if let Err(response) = authorize_request(&state, &headers, query.access_token.as_deref()) { return response; }
    if !body.is_empty() { return (StatusCode::BAD_REQUEST, "ping body must be empty").into_response(); }
    let session_id = match parse_session_id(&session_id) { Ok(value) => value, Err(response) => return response };
    match state.supervisor.ping(session_id).await {
        Ok(()) => StatusCode::ACCEPTED.into_response(),
        Err(error) => ingress_error_response(error),
    }
}

fn ingress_error_response(error: IngressError) -> Response {
    match error {
        IngressError::NoAvailableWorker => (StatusCode::SERVICE_UNAVAILABLE, "no worker available").into_response(),
        IngressError::SupervisorFull => (StatusCode::SERVICE_UNAVAILABLE, "supervisor queue is full").into_response(),
        IngressError::SupervisorUnavailable => (StatusCode::SERVICE_UNAVAILABLE, "ingress is unavailable").into_response(),
        IngressError::SessionNotFound => (StatusCode::NOT_FOUND, "session not found or inactive").into_response(),
        IngressError::DuplicateSession => (StatusCode::CONFLICT, "session id is already active").into_response(),
        IngressError::WorkerMailboxFull => (StatusCode::SERVICE_UNAVAILABLE, "worker queue is full").into_response(),
        IngressError::WorkerFailed | IngressError::StorageFailure => (StatusCode::INTERNAL_SERVER_ERROR, "ingress worker failed").into_response(),
    }
}

fn parse_session_id(value: &str) -> Result<Id128, Response> {
    Id128::parse_hex(value).map_err(|error| (StatusCode::BAD_REQUEST, error).into_response())
}

fn authorize_request(state: &AppState, headers: &HeaderMap, query_token: Option<&str>) -> Result<(), Response> {
    let token = extract_access_token(headers, query_token)
        .ok_or_else(|| (StatusCode::UNAUTHORIZED, "access token required").into_response())?;
    let claims = decode_token(&state.auth_config, &token)
        .map_err(|_| (StatusCode::UNAUTHORIZED, "invalid access token").into_response())?;
    authorize(&claims, AccessScope::Write).map_err(|error| (StatusCode::FORBIDDEN, error).into_response())
}

fn extract_access_token(headers: &HeaderMap, query_token: Option<&str>) -> Option<String> {
    query_token.filter(|value| !value.is_empty()).map(ToString::to_string).or_else(|| {
        headers.get("authorization").and_then(|value| value.to_str().ok())
            .and_then(|value| value.strip_prefix("Bearer ")).filter(|value| !value.is_empty()).map(ToString::to_string)
    })
}

async fn add_no_store(mut response: Response) -> Response {
    response.headers_mut().insert("cache-control", HeaderValue::from_static("no-store"));
    response
}

async fn handle_options() -> impl IntoResponse { StatusCode::NO_CONTENT }
