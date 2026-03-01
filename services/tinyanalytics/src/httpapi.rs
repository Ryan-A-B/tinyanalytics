use axum::body::Bytes;
use axum::extract::{Query, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::oneshot;
use tower_http::cors::{AllowHeaders, AllowOrigin, CorsLayer};

use crate::models::{
    AppState, IngestEvent, KeepAliveResponse, SessionCreateResponse, SummaryQuery, SummaryResponse,
    WorkerMessage,
};
use crate::parser::parse_ingest_event;
use crate::storage::{floor_to_hour_bucket_start, now_utc_millis, ONE_HOUR_MILLIS};

pub(crate) fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/v0/sessions", post(handle_create_session).options(handle_options))
        .route("/v0/events", post(handle_events).options(handle_options))
        .route("/v0/summary", get(handle_summary).options(handle_options))
        .layer(
            CorsLayer::new()
                .allow_origin(AllowOrigin::mirror_request())
                .allow_methods([Method::GET, Method::POST, Method::OPTIONS])
                .allow_headers(AllowHeaders::mirror_request())
                .allow_credentials(true),
        )
        .with_state(state)
}

async fn handle_create_session(State(state): State<AppState>) -> impl IntoResponse {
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

async fn handle_events(State(state): State<AppState>, body: Bytes) -> impl IntoResponse {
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
    Query(query): Query<SummaryQuery>,
) -> impl IntoResponse {
    if query.bucket != "1h" {
        return (StatusCode::BAD_REQUEST, "bucket must be 1h").into_response();
    }

    if query.index > 0 {
        return (StatusCode::BAD_REQUEST, "index must be 0 or negative").into_response();
    }

    let now_millis = now_utc_millis();
    let current_bucket_start = floor_to_hour_bucket_start(now_millis);
    let target_bucket_start = current_bucket_start + (query.index as i64 * ONE_HOUR_MILLIS);

    let (respond_sender, respond_receiver) = oneshot::channel();
    let worker_message = WorkerMessage::GetSummary {
        bucket_start_millis: target_bucket_start,
        respond_to: respond_sender,
    };

    if state.worker_sender.send(worker_message).await.is_err() {
        return (StatusCode::INTERNAL_SERVER_ERROR, "worker not available").into_response();
    }

    match respond_receiver.await {
        Ok(Ok(summary)) => Json(SummaryResponse {
            total_page_views: summary.total_page_views,
            pages: summary.pages,
            total_visits: summary.total_visits,
            avg_visit_duration_seconds: summary.avg_visit_duration_seconds,
            bounce_rate: summary.bounce_rate,
            sessions_by_referrer: summary.sessions_by_referrer,
            sessions_by_entry_page: summary.sessions_by_entry_page,
        })
        .into_response(),
        Ok(Err(error_message)) => {
            (StatusCode::INTERNAL_SERVER_ERROR, format!("summary failed: {error_message}")).into_response()
        }
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, "worker response channel closed").into_response(),
    }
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
