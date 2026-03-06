use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::oneshot;
use tower_http::cors::{AllowHeaders, AllowOrigin, CorsLayer};

use crate::auth::{authorize, decode_token, AccessScope};
use crate::models::{
    AccessTokenQuery, AppState, IngestEvent, KeepAliveResponse, SessionCreateResponse, Summary,
    SummaryQuery, SummaryRangeBucketResponse, SummaryRangeQuery, SummaryRangeResponse, SummaryResponse,
    WorkerMessage,
};
use crate::parser::parse_ingest_event;
use crate::storage::{floor_to_hour_bucket_start, now_utc_millis, ONE_HOUR_MILLIS};

const ONE_DAY_MILLIS: i64 = 24 * ONE_HOUR_MILLIS;
const MAX_SUMMARY_RANGE_BUCKETS: i32 = 168;

pub(crate) fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/v0/sessions", post(handle_create_session).options(handle_options))
        .route("/v0/events", post(handle_events).options(handle_options))
        .route("/v0/summary", get(handle_summary).options(handle_options))
        .route("/v0/summary/range", get(handle_summary_range).options(handle_options))
        .layer(
            CorsLayer::new()
                .allow_origin(AllowOrigin::mirror_request())
                .allow_methods([Method::GET, Method::POST, Method::OPTIONS])
                .allow_headers(AllowHeaders::mirror_request())
                .allow_credentials(true),
        )
        .with_state(state)
}

async fn handle_create_session(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<AccessTokenQuery>,
) -> impl IntoResponse {
    if let Err(response) = authorize_request(&state, &headers, query.access_token.as_deref(), AccessScope::Write)
    {
        return response;
    }

    let (respond_sender, respond_receiver) = oneshot::channel();
    let worker_message = WorkerMessage::CreateSession {
        event_time_millis: now_utc_millis(),
        respond_to: respond_sender,
    };

    match state.worker_sender.try_send(worker_message) {
        Ok(()) => {}
        Err(TrySendError::Full(_)) => {
            return (StatusCode::TOO_MANY_REQUESTS, "ingest queue is full").into_response();
        }
        Err(TrySendError::Closed(_)) => {
            return (StatusCode::INTERNAL_SERVER_ERROR, "worker not available").into_response();
        }
    }

    match respond_receiver.await {
        Ok(Ok(output)) => Json(SessionCreateResponse {
            session_id: output.session_id,
            expires_at_millis: output.expires_at_millis,
            ttl_seconds: output.ttl_seconds,
            heartbeat_interval_seconds: output.heartbeat_interval_seconds,
        })
        .into_response(),
        Ok(Err(error_message)) => {
            if error_message == "session capacity reached" {
                return (StatusCode::TOO_MANY_REQUESTS, error_message).into_response();
            }
            (StatusCode::INTERNAL_SERVER_ERROR, format!("create session failed: {error_message}")).into_response()
        }
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, "worker response channel closed").into_response(),
    }
}

async fn handle_events(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<AccessTokenQuery>,
    body: Bytes,
) -> impl IntoResponse {
    if let Err(response) = authorize_request(&state, &headers, query.access_token.as_deref(), AccessScope::Write)
    {
        return response;
    }

    println!("[events] request received: bytes={}", body.len());
    let ingest_event = match parse_ingest_event(&body) {
        Ok(value) => value,
        Err(error_message) => {
            println!("[events] parse failed: {error_message}");
            return (StatusCode::BAD_REQUEST, error_message).into_response();
        }
    };

    match ingest_event {
        IngestEvent::PageView(event) => {
            println!(
                "[events] parsed page_view: ts={} path={} referrer_present={}",
                event.event_time_millis,
                event.path,
                event.referrer.is_some()
            );
            let (respond_sender, respond_receiver) = oneshot::channel();
            let worker_message = WorkerMessage::Ingest {
                event,
                respond_to: respond_sender,
            };

            match state.worker_sender.try_send(worker_message) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => {
                    println!("[events] queue full");
                    return (StatusCode::TOO_MANY_REQUESTS, "ingest queue is full").into_response();
                }
                Err(TrySendError::Closed(_)) => {
                    println!("[events] worker channel closed");
                    return (StatusCode::INTERNAL_SERVER_ERROR, "worker not available").into_response();
                }
            }

            match respond_receiver.await {
                Ok(Ok(())) => StatusCode::ACCEPTED.into_response(),
                Ok(Err(error_message)) => {
                    println!("[events] page_view failed: {error_message}");
                    if error_message == "session not found" || error_message == "session expired" {
                        return (StatusCode::GONE, error_message).into_response();
                    }
                    (StatusCode::INTERNAL_SERVER_ERROR, format!("ingest failed: {error_message}")).into_response()
                }
                Err(_) => {
                    (StatusCode::INTERNAL_SERVER_ERROR, "worker response channel closed").into_response()
                }
            }
        }
        IngestEvent::KeepAlive(event) => {
            println!(
                "[events] parsed keepalive: ts={} session_id={}",
                event.event_time_millis, event.session_id
            );
            let (respond_sender, respond_receiver) = oneshot::channel();
            let worker_message = WorkerMessage::KeepAlive {
                event,
                respond_to: respond_sender,
            };

            match state.worker_sender.try_send(worker_message) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => {
                    println!("[events] queue full");
                    return (StatusCode::TOO_MANY_REQUESTS, "ingest queue is full").into_response();
                }
                Err(TrySendError::Closed(_)) => {
                    println!("[events] worker channel closed");
                    return (StatusCode::INTERNAL_SERVER_ERROR, "worker not available").into_response();
                }
            }

            match respond_receiver.await {
                Ok(Ok(output)) => Json(KeepAliveResponse {
                    session_id: output.session_id,
                    expires_at_millis: output.expires_at_millis,
                })
                .into_response(),
                Ok(Err(error_message)) => {
                    println!("[events] keepalive failed: {error_message}");
                    if error_message == "session not found" || error_message == "session expired" {
                        return (StatusCode::GONE, error_message).into_response();
                    }
                    (StatusCode::INTERNAL_SERVER_ERROR, format!("keepalive failed: {error_message}"))
                        .into_response()
                }
                Err(_) => {
                    (StatusCode::INTERNAL_SERVER_ERROR, "worker response channel closed").into_response()
                }
            }
        }
    }
}

async fn handle_summary(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<SummaryQuery>,
) -> impl IntoResponse {
    if let Err(response) =
        authorize_request(&state, &headers, query.access_token.as_deref(), AccessScope::Read)
    {
        return response;
    }

    if query.bucket != "1h" {
        return (StatusCode::BAD_REQUEST, "bucket must be 1h").into_response();
    }

    if query.index > 0 {
        return (StatusCode::BAD_REQUEST, "index must be 0 or negative").into_response();
    }

    let now_millis = now_utc_millis();
    let current_bucket_start = floor_to_hour_bucket_start(now_millis);
    let target_bucket_start = current_bucket_start + (query.index as i64 * ONE_HOUR_MILLIS);

    match fetch_summary_for_bucket(&state, target_bucket_start).await {
        Ok(summary) => Json(summary_to_response(summary)).into_response(),
        Err(error_message) => {
            (StatusCode::INTERNAL_SERVER_ERROR, format!("summary failed: {error_message}")).into_response()
        }
    }
}

async fn handle_summary_range(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<SummaryRangeQuery>,
) -> impl IntoResponse {
    if let Err(response) =
        authorize_request(&state, &headers, query.access_token.as_deref(), AccessScope::Read)
    {
        return response;
    }

    if query.bucket != "1h" {
        return (StatusCode::BAD_REQUEST, "bucket must be 1h").into_response();
    }

    let now_bucket_start = floor_to_hour_bucket_start(now_utc_millis());
    let resolved_indices = match resolve_range_indices(&query, now_bucket_start) {
        Ok(value) => value,
        Err(error_message) => return (StatusCode::BAD_REQUEST, error_message).into_response(),
    };
    let (start_index, end_index) = resolved_indices;

    let mut buckets = Vec::with_capacity((end_index - start_index + 1) as usize);
    for index in start_index..=end_index {
        let target_bucket_start = now_bucket_start + (index as i64 * ONE_HOUR_MILLIS);
        let summary = match fetch_summary_for_bucket(&state, target_bucket_start).await {
            Ok(value) => value,
            Err(error_message) => {
                return (StatusCode::INTERNAL_SERVER_ERROR, format!("summary failed: {error_message}"))
                    .into_response();
            }
        };
        buckets.push(summary_to_range_bucket_response(index, target_bucket_start, summary));
    }

    Json(SummaryRangeResponse {
        bucket: "1h".to_string(),
        start_index,
        end_index,
        buckets,
    })
    .into_response()
}

fn resolve_range_indices(query: &SummaryRangeQuery, now_bucket_start: i64) -> Result<(i32, i32), &'static str> {
    let (start_index, end_index) = match query.preset.as_deref() {
        Some("last_24h") => {
            if query.start_index.is_some() || query.end_index.is_some() {
                return Err("preset cannot be combined with start_index/end_index");
            }
            (-23, 0)
        }
        Some("today") => {
            if query.start_index.is_some() || query.end_index.is_some() {
                return Err("preset cannot be combined with start_index/end_index");
            }
            let midnight_bucket_start = now_bucket_start - now_bucket_start.rem_euclid(ONE_DAY_MILLIS);
            let start_index = ((midnight_bucket_start - now_bucket_start) / ONE_HOUR_MILLIS) as i32;
            (start_index, 0)
        }
        Some(_) => return Err("preset must be one of: last_24h, today"),
        None => match (query.start_index, query.end_index) {
            (Some(start), Some(end)) => (start, end),
            _ => return Err("provide start_index and end_index, or preset"),
        },
    };

    if start_index > end_index {
        return Err("start_index must be less than or equal to end_index");
    }
    if end_index > 0 {
        return Err("end_index must be 0 or negative");
    }
    if start_index > 0 {
        return Err("start_index must be 0 or negative");
    }
    let bucket_count = end_index - start_index + 1;
    if bucket_count > MAX_SUMMARY_RANGE_BUCKETS {
        return Err("requested range is too large");
    }

    Ok((start_index, end_index))
}

async fn fetch_summary_for_bucket(state: &AppState, bucket_start_millis: i64) -> Result<Summary, String> {
    let (respond_sender, respond_receiver) = oneshot::channel();
    let worker_message = WorkerMessage::GetSummary {
        bucket_start_millis,
        respond_to: respond_sender,
    };

    if state.worker_sender.send(worker_message).await.is_err() {
        return Err("worker not available".to_string());
    }

    match respond_receiver.await {
        Ok(result) => result,
        Err(_) => Err("worker response channel closed".to_string()),
    }
}

fn summary_to_response(summary: Summary) -> SummaryResponse {
    SummaryResponse {
        total_page_views: summary.total_page_views,
        pages: summary.pages,
        total_visits: summary.total_visits,
        avg_visit_duration_seconds: summary.avg_visit_duration_seconds,
        bounce_rate: summary.bounce_rate,
        sessions_by_referrer: summary.sessions_by_referrer,
        sessions_by_entry_page: summary.sessions_by_entry_page,
    }
}

fn summary_to_range_bucket_response(
    index: i32,
    bucket_start_millis: i64,
    summary: Summary,
) -> SummaryRangeBucketResponse {
    SummaryRangeBucketResponse {
        index,
        bucket_start_millis,
        total_page_views: summary.total_page_views,
        pages: summary.pages,
        total_visits: summary.total_visits,
        avg_visit_duration_seconds: summary.avg_visit_duration_seconds,
        bounce_rate: summary.bounce_rate,
        sessions_by_referrer: summary.sessions_by_referrer,
        sessions_by_entry_page: summary.sessions_by_entry_page,
    }
}

fn authorize_request(
    state: &AppState,
    headers: &HeaderMap,
    query_token: Option<&str>,
    required_scope: AccessScope,
) -> Result<(), axum::response::Response> {
    let token = match extract_access_token(headers, query_token) {
        Some(value) => value,
        None => return Err((StatusCode::UNAUTHORIZED, "access token required").into_response()),
    };

    let claims = match decode_token(&state.auth_config, &token) {
        Ok(value) => value,
        Err(_) => return Err((StatusCode::UNAUTHORIZED, "invalid access token").into_response()),
    };

    if let Err(error_message) = authorize(&claims, required_scope) {
        return Err((StatusCode::FORBIDDEN, error_message).into_response());
    }

    Ok(())
}

fn extract_access_token(headers: &HeaderMap, query_token: Option<&str>) -> Option<String> {
    if let Some(value) = query_token {
        if !value.is_empty() {
            return Some(value.to_string());
        }
    }

    if let Some(header_value) = headers.get("authorization") {
        if let Ok(header_text) = header_value.to_str() {
            if let Some(token) = header_text.strip_prefix("Bearer ") {
                if !token.is_empty() {
                    return Some(token.to_string());
                }
            }
        }
    }

    None
}

async fn handle_options(headers: HeaderMap) -> impl IntoResponse {
    let origin = headers
        .get("origin")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("<none>");
    let request_method = headers
        .get("access-control-request-method")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("<none>");
    let request_headers = headers
        .get("access-control-request-headers")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("<none>");

    println!(
        "[cors] preflight: origin={} method={} headers={}",
        origin, request_method, request_headers
    );

    StatusCode::NO_CONTENT
}
