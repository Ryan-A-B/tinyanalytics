use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use rusqlite::Connection;
use tokio::sync::mpsc;
use tower::ServiceExt;

use crate::auth::{create_token, AccessScope, AuthConfig};
use crate::httpapi::build_router;
use crate::models::{AppState, CurrentBucketState, PageViewEvent, RunWorkerConfig};
use crate::parser::parse_page_view_event;
use crate::session::{create_session, expire_sessions, new_session_store, touch_session};
use crate::storage::{
    floor_to_hour_bucket_start, flush_current_bucket, hash_len_key, initialize_schema, load_current_bucket_state,
    now_utc_millis, summary_for_current_bucket, summary_for_historical_bucket, upsert_dictionary_value,
    ONE_HOUR_MILLIS,
};
use crate::worker::{ingest_page_view, run_worker};

fn encode_page_view_payload(
    event_time_millis: i64,
    session_id: Option<u64>,
    path: &str,
    referrer: Option<&str>,
) -> Vec<u8> {
    let path_bytes = path.as_bytes();
    let referrer_text = referrer.unwrap_or("");
    let referrer_bytes = referrer_text.as_bytes();

    let session_bytes_len = if session_id.is_some() { 8 } else { 0 };
    let payload_size = 8 + session_bytes_len + 2 + path_bytes.len() + 2 + referrer_bytes.len();
    let mut payload = Vec::with_capacity(payload_size);

    payload.extend_from_slice(&event_time_millis.to_le_bytes());
    if let Some(value) = session_id {
        payload.extend_from_slice(&value.to_le_bytes());
    }
    payload.extend_from_slice(&(path_bytes.len() as u16).to_le_bytes());
    payload.extend_from_slice(path_bytes);
    payload.extend_from_slice(&(referrer_bytes.len() as u16).to_le_bytes());
    payload.extend_from_slice(referrer_bytes);

    payload
}

fn wrap_event_payload(event_type: u8, payload: Vec<u8>) -> Vec<u8> {
    let mut wrapped = Vec::with_capacity(1 + payload.len());
    wrapped.push(event_type);
    wrapped.extend_from_slice(&payload);
    wrapped
}

fn create_current_bucket_state(bucket_start_millis: i64) -> CurrentBucketState {
    CurrentBucketState {
        bucket_start_millis,
        total_page_views: 0,
        pages: HashMap::new(),
        total_visits: 0,
        completed_visits: 0,
        total_visit_duration_seconds: 0,
        bounce_visits: 0,
        direct_sessions: 0,
        sessions_by_referrer: HashMap::new(),
        sessions_by_entry_page: HashMap::new(),
    }
}

fn create_test_db_path() -> PathBuf {
    let unique = format!("tinyanalytics_test_{}_{}.db", std::process::id(), now_utc_millis());
    std::env::temp_dir().join(unique)
}

fn test_auth_config() -> AuthConfig {
    AuthConfig {
        jwt_secret: "test-jwt-secret".to_string(),
    }
}

fn test_write_token(config: &AuthConfig) -> String {
    create_token(config, AccessScope::Write, Some("test-writer".to_string()), 0)
        .expect("expected write token creation")
}

fn test_read_token(config: &AuthConfig) -> String {
    create_token(config, AccessScope::Read, Some("test-reader".to_string()), 0)
        .expect("expected read token creation")
}

#[test]
fn parse_page_view_event_parses_valid_payload() {
    let payload = encode_page_view_payload(1_700_000_000_000, Some(123), "/pricing", Some("https://example.com"));

    let event = parse_page_view_event(&payload).expect("expected payload parsing to succeed");

    assert_eq!(event.event_time_millis, 1_700_000_000_000);
    assert_eq!(event.session_id, Some(123));
    assert_eq!(event.path, "/pricing");
    assert_eq!(event.referrer, Some("https://example.com".to_string()));
}

#[test]
fn parse_page_view_event_rejects_empty_path() {
    let payload = encode_page_view_payload(1_700_000_000_000, Some(123), "", None);

    let error = parse_page_view_event(&payload).expect_err("expected empty path payload to fail");

    assert_eq!(error, "path cannot be empty");
}

#[test]
fn parse_page_view_event_rejects_trailing_bytes() {
    let mut payload = encode_page_view_payload(1_700_000_000_000, Some(123), "/home", None);
    payload.push(99);

    let error = parse_page_view_event(&payload).expect_err("expected trailing bytes payload to fail");

    assert_eq!(error, "payload has trailing bytes");
}

#[test]
fn ingest_page_view_updates_current_bucket_summary() {
    let mut connection = Connection::open_in_memory().expect("expected sqlite in-memory connection");
    initialize_schema(&mut connection).expect("expected schema initialization to succeed");

    let bucket_start_millis = floor_to_hour_bucket_start(1_700_000_000_000);
    let mut current_bucket_state = create_current_bucket_state(bucket_start_millis);
    let mut session_store = new_session_store(1000, 12_000);

    ingest_page_view(
        &mut connection,
        &mut current_bucket_state,
        &mut session_store,
        PageViewEvent {
            event_time_millis: bucket_start_millis + 10_000,
            session_id: None,
            path: "/".to_string(),
            referrer: Some("https://example.com".to_string()),
        },
    )
    .expect("expected first ingest to succeed");

    ingest_page_view(
        &mut connection,
        &mut current_bucket_state,
        &mut session_store,
        PageViewEvent {
            event_time_millis: bucket_start_millis + 12_000,
            session_id: None,
            path: "/".to_string(),
            referrer: None,
        },
    )
    .expect("expected second ingest to succeed");

    ingest_page_view(
        &mut connection,
        &mut current_bucket_state,
        &mut session_store,
        PageViewEvent {
            event_time_millis: bucket_start_millis + 20_000,
            session_id: None,
            path: "/pricing".to_string(),
            referrer: None,
        },
    )
    .expect("expected third ingest to succeed");

    let summary = summary_for_current_bucket(&mut connection, &current_bucket_state)
        .expect("expected current bucket summary to succeed");

    assert_eq!(summary.total_page_views, 3);
    assert_eq!(summary.pages.get("/").copied(), Some(2));
    assert_eq!(summary.pages.get("/pricing").copied(), Some(1));
}

#[test]
fn ingest_page_view_for_historical_bucket_is_persisted() {
    let mut connection = Connection::open_in_memory().expect("expected sqlite in-memory connection");
    initialize_schema(&mut connection).expect("expected schema initialization to succeed");

    let current_bucket_start = floor_to_hour_bucket_start(1_700_000_000_000);
    let historical_bucket_start = current_bucket_start - ONE_HOUR_MILLIS;
    let mut current_bucket_state = create_current_bucket_state(current_bucket_start);
    let mut session_store = new_session_store(1000, 12_000);

    ingest_page_view(
        &mut connection,
        &mut current_bucket_state,
        &mut session_store,
        PageViewEvent {
            event_time_millis: historical_bucket_start + 10_000,
            session_id: None,
            path: "/checkout".to_string(),
            referrer: None,
        },
    )
    .expect("expected historical ingest to succeed");

    let summary = summary_for_historical_bucket(&mut connection, historical_bucket_start)
        .expect("expected historical summary to succeed");

    assert_eq!(summary.total_page_views, 1);
    assert_eq!(summary.pages.get("/checkout").copied(), Some(1));
}

#[test]
fn load_current_bucket_state_restores_persisted_pageviews() {
    let mut connection = Connection::open_in_memory().expect("expected sqlite in-memory connection");
    initialize_schema(&mut connection).expect("expected schema initialization to succeed");

    let bucket_start_millis = floor_to_hour_bucket_start(1_700_000_000_000);
    let mut current_bucket_state = create_current_bucket_state(bucket_start_millis);
    current_bucket_state.total_page_views = 3;
    current_bucket_state.pages.insert(hash_len_key("/"), 2);
    current_bucket_state.pages.insert(hash_len_key("/pricing"), 1);

    upsert_dictionary_value(&mut connection, hash_len_key("/"), "/")
        .expect("expected root dictionary write");
    upsert_dictionary_value(&mut connection, hash_len_key("/pricing"), "/pricing")
        .expect("expected pricing dictionary write");
    flush_current_bucket(&mut connection, &current_bucket_state).expect("expected current bucket flush");

    let restored_state =
        load_current_bucket_state(&mut connection, bucket_start_millis).expect("expected current bucket load");
    let restored_summary = summary_for_current_bucket(&mut connection, &restored_state)
        .expect("expected restored current bucket summary");

    assert_eq!(restored_summary.total_page_views, 3);
    assert_eq!(restored_summary.pages.get("/").copied(), Some(2));
    assert_eq!(restored_summary.pages.get("/pricing").copied(), Some(1));
}

#[tokio::test]
async fn integration_post_page_view_then_summary_increments() {
    let test_db_path = create_test_db_path();
    let test_db_path_string = test_db_path
        .to_str()
        .expect("expected temp db path to be utf-8")
        .to_string();

    let (worker_sender, worker_receiver) = mpsc::channel(64);
    tokio::spawn(run_worker(
        worker_receiver,
        test_db_path_string,
        RunWorkerConfig {
            max_sessions: 1000,
            session_ttl_seconds: 12,
        },
        None,
    ));

    let auth_config = test_auth_config();
    let write_token = test_write_token(&auth_config);
    let app = build_router(AppState {
        worker_sender,
        auth_config,
    });

    let create_session_request = Request::builder()
        .method("POST")
        .uri(format!("/v0/sessions?access_token={write_token}"))
        .body(Body::empty())
        .expect("expected valid session request");
    let create_session_response = app
        .clone()
        .oneshot(create_session_request)
        .await
        .expect("expected create session response");
    assert_eq!(create_session_response.status(), StatusCode::OK);
    let create_session_body = to_bytes(create_session_response.into_body(), usize::MAX)
        .await
        .expect("expected create session body");
    let create_session_json: serde_json::Value =
        serde_json::from_slice(&create_session_body).expect("expected create session json");
    let session_id = create_session_json["session_id"].as_u64().expect("expected session id");

    let post_payload = wrap_event_payload(1, encode_page_view_payload(
        now_utc_millis(),
        Some(session_id),
        "/integration",
        Some("https://example.com"),
    ));
    let post_request = Request::builder()
        .method("POST")
        .uri(format!("/v0/events?access_token={write_token}"))
        .header("content-type", "application/octet-stream")
        .body(Body::from(post_payload))
        .expect("expected valid post request");

    let post_response = app
        .clone()
        .oneshot(post_request)
        .await
        .expect("expected post response");
    assert_eq!(post_response.status(), StatusCode::ACCEPTED);

    let read_token = test_read_token(&test_auth_config());
    let summary_request = Request::builder()
        .method("GET")
        .uri(format!(
            "/v0/summary?bucket=1h&index=0&access_token={read_token}"
        ))
        .body(Body::empty())
        .expect("expected valid summary request");

    let summary_response = app
        .oneshot(summary_request)
        .await
        .expect("expected summary response");
    assert_eq!(summary_response.status(), StatusCode::OK);

    let summary_body = to_bytes(summary_response.into_body(), usize::MAX)
        .await
        .expect("expected summary response body bytes");
    let summary_json: serde_json::Value =
        serde_json::from_slice(&summary_body).expect("expected valid summary json");

    assert_eq!(summary_json["total_page_views"], 1);
    assert_eq!(summary_json["pages"]["/integration"], 1);

    let _ = fs::remove_file(test_db_path);
}

#[tokio::test]
async fn integration_summary_range_supports_presets_and_explicit_indices() {
    let test_db_path = create_test_db_path();
    let test_db_path_string = test_db_path
        .to_str()
        .expect("expected temp db path to be utf-8")
        .to_string();

    let (worker_sender, worker_receiver) = mpsc::channel(64);
    tokio::spawn(run_worker(
        worker_receiver,
        test_db_path_string,
        RunWorkerConfig {
            max_sessions: 1000,
            session_ttl_seconds: 12,
        },
        None,
    ));

    let auth_config = test_auth_config();
    let write_token = test_write_token(&auth_config);
    let read_token = test_read_token(&auth_config);
    let app = build_router(AppState {
        worker_sender,
        auth_config,
    });

    let create_session_request = Request::builder()
        .method("POST")
        .uri(format!("/v0/sessions?access_token={write_token}"))
        .body(Body::empty())
        .expect("expected valid session request");
    let create_session_response = app
        .clone()
        .oneshot(create_session_request)
        .await
        .expect("expected create session response");
    assert_eq!(create_session_response.status(), StatusCode::OK);
    let create_session_body = to_bytes(create_session_response.into_body(), usize::MAX)
        .await
        .expect("expected create session body");
    let create_session_json: serde_json::Value =
        serde_json::from_slice(&create_session_body).expect("expected create session json");
    let session_id = create_session_json["session_id"].as_u64().expect("expected session id");

    let post_payload = wrap_event_payload(1, encode_page_view_payload(
        now_utc_millis(),
        Some(session_id),
        "/range",
        Some("https://example.com"),
    ));
    let post_request = Request::builder()
        .method("POST")
        .uri(format!("/v0/events?access_token={write_token}"))
        .header("content-type", "application/octet-stream")
        .body(Body::from(post_payload))
        .expect("expected valid post request");
    let post_response = app
        .clone()
        .oneshot(post_request)
        .await
        .expect("expected post response");
    assert_eq!(post_response.status(), StatusCode::ACCEPTED);

    let preset_range_request = Request::builder()
        .method("GET")
        .uri(format!(
            "/v0/summary/range?bucket=1h&preset=last_24h&access_token={read_token}"
        ))
        .body(Body::empty())
        .expect("expected valid preset summary range request");
    let preset_range_response = app
        .clone()
        .oneshot(preset_range_request)
        .await
        .expect("expected preset summary range response");
    assert_eq!(preset_range_response.status(), StatusCode::OK);
    let preset_range_body = to_bytes(preset_range_response.into_body(), usize::MAX)
        .await
        .expect("expected preset summary range body");
    let preset_range_json: serde_json::Value =
        serde_json::from_slice(&preset_range_body).expect("expected valid preset summary range json");

    assert_eq!(preset_range_json["start_index"], -23);
    assert_eq!(preset_range_json["end_index"], 0);
    assert_eq!(preset_range_json["buckets"].as_array().map(|v| v.len()), Some(24));
    assert_eq!(preset_range_json["buckets"][23]["index"], 0);
    assert_eq!(preset_range_json["buckets"][23]["total_page_views"], 1);
    assert_eq!(preset_range_json["buckets"][23]["pages"]["/range"], 1);

    let explicit_range_request = Request::builder()
        .method("GET")
        .uri(format!(
            "/v0/summary/range?bucket=1h&start_index=-2&end_index=0&access_token={read_token}"
        ))
        .body(Body::empty())
        .expect("expected valid explicit summary range request");
    let explicit_range_response = app
        .clone()
        .oneshot(explicit_range_request)
        .await
        .expect("expected explicit summary range response");
    assert_eq!(explicit_range_response.status(), StatusCode::OK);
    let explicit_range_body = to_bytes(explicit_range_response.into_body(), usize::MAX)
        .await
        .expect("expected explicit summary range body");
    let explicit_range_json: serde_json::Value =
        serde_json::from_slice(&explicit_range_body).expect("expected valid explicit summary range json");
    assert_eq!(explicit_range_json["start_index"], -2);
    assert_eq!(explicit_range_json["end_index"], 0);
    assert_eq!(explicit_range_json["buckets"].as_array().map(|v| v.len()), Some(3));
    assert_eq!(explicit_range_json["buckets"][2]["index"], 0);
    assert_eq!(explicit_range_json["buckets"][2]["pages"]["/range"], 1);

    let today_range_request = Request::builder()
        .method("GET")
        .uri(format!(
            "/v0/summary/range?bucket=1h&preset=today&access_token={read_token}"
        ))
        .body(Body::empty())
        .expect("expected valid today summary range request");
    let today_range_response = app
        .oneshot(today_range_request)
        .await
        .expect("expected today summary range response");
    assert_eq!(today_range_response.status(), StatusCode::OK);
    let today_range_body = to_bytes(today_range_response.into_body(), usize::MAX)
        .await
        .expect("expected today summary range body");
    let today_range_json: serde_json::Value =
        serde_json::from_slice(&today_range_body).expect("expected valid today summary range json");

    let bucket_count = today_range_json["buckets"]
        .as_array()
        .map(|value| value.len())
        .expect("expected today range buckets array");
    assert!(bucket_count >= 1);
    assert!(bucket_count <= 24);
    assert_eq!(today_range_json["end_index"], 0);

    let _ = fs::remove_file(test_db_path);
}

#[test]
fn session_expiry_updates_visit_duration_and_bounce_metrics() {
    let mut connection = Connection::open_in_memory().expect("expected sqlite in-memory connection");
    initialize_schema(&mut connection).expect("expected schema initialization to succeed");

    let bucket_start_millis = floor_to_hour_bucket_start(1_700_000_000_000);
    let mut current_bucket_state = create_current_bucket_state(bucket_start_millis);
    let mut session_store = new_session_store(10, 12_000);

    let session = create_session(
        &mut current_bucket_state,
        &mut session_store,
        bucket_start_millis + 1_000,
    )
    .expect("expected session creation");

    touch_session(
        &mut session_store,
        session.session_id,
        bucket_start_millis + 6_000,
        true,
        Some(hash_len_key("/landing")),
        Some(hash_len_key("https://google.com")),
    )
    .expect("expected first page view touch");
    current_bucket_state.total_visits = current_bucket_state.total_visits.saturating_add(1);
    *current_bucket_state
        .sessions_by_entry_page
        .entry(hash_len_key("/landing"))
        .or_insert(0) += 1;
    *current_bucket_state
        .sessions_by_referrer
        .entry(hash_len_key("https://google.com"))
        .or_insert(0) += 1;
    touch_session(
        &mut session_store,
        session.session_id,
        bucket_start_millis + 11_000,
        true,
        Some(hash_len_key("/pricing")),
        Some(hash_len_key("https://bing.com")),
    )
    .expect("expected second page view touch");

    expire_sessions(
        &mut current_bucket_state,
        &mut session_store,
        bucket_start_millis + 24_000,
    )
    .expect("expected session expiry sweep");

    upsert_dictionary_value(&mut connection, hash_len_key("/landing"), "/landing")
        .expect("expected entry page dictionary write");
    upsert_dictionary_value(
        &mut connection,
        hash_len_key("https://google.com"),
        "https://google.com",
    )
    .expect("expected referrer dictionary write");

    let summary =
        summary_for_current_bucket(&mut connection, &current_bucket_state).expect("expected summary generation");

    assert_eq!(summary.total_visits, 1);
    assert_eq!(current_bucket_state.completed_visits, 1);
    assert_eq!(current_bucket_state.bounce_visits, 0);
    assert_eq!(current_bucket_state.total_visit_duration_seconds, 10);
    assert_eq!(summary.avg_visit_duration_seconds, 10.0);
    assert_eq!(summary.bounce_rate, 0.0);
    assert_eq!(summary.sessions_by_entry_page.get("/landing").copied(), Some(1));
    assert_eq!(
        summary
            .sessions_by_referrer
            .get("https://google.com")
            .copied(),
        Some(1)
    );
}
