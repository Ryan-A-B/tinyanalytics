use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

use crate::auth::{create_token, AccessScope, AuthConfig};
use crate::httpapi::build_router;
use crate::models::{AppState, KeepAliveEvent, PageViewEvent};
use crate::parser::parse_page_view_event;
use crate::session::SessionRegistry;
use crate::storage::{
    now_utc_millis, remove_stale_unmanifested_files, repair_manifest_for_test,
    utc_date_for_test, StorageRuntime, SESSION_BUFFER_CAPACITY,
};

static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

fn encode_page_view_payload(
    event_time_millis: i64,
    session_id: u64,
    path: &str,
    referrer: Option<&str>,
) -> Vec<u8> {
    let path_bytes = path.as_bytes();
    let referrer_bytes = referrer.unwrap_or("").as_bytes();
    let mut payload = Vec::with_capacity(20 + path_bytes.len() + referrer_bytes.len());
    payload.extend_from_slice(&event_time_millis.to_le_bytes());
    payload.extend_from_slice(&session_id.to_le_bytes());
    payload.extend_from_slice(&(path_bytes.len() as u16).to_le_bytes());
    payload.extend_from_slice(path_bytes);
    payload.extend_from_slice(&(referrer_bytes.len() as u16).to_le_bytes());
    payload.extend_from_slice(referrer_bytes);
    payload
}

fn test_directory(label: &str) -> PathBuf {
    let counter = TEST_COUNTER.fetch_add(1, Ordering::Relaxed);
    std::env::temp_dir().join(format!(
        "tinyanalytics_{label}_{}_{}_{}",
        std::process::id(),
        now_utc_millis(),
        counter
    ))
}

fn test_auth_config() -> AuthConfig {
    AuthConfig {
        jwt_secret: "test-jwt-secret".to_string(),
    }
}

fn test_write_token(config: &AuthConfig) -> String {
    create_token(
        config,
        AccessScope::Write,
        Some("test-writer".to_string()),
        0,
    )
    .expect("write token should be created")
}

fn create_registry(
    storage: &StorageRuntime,
    max_sessions: usize,
    ttl: Duration,
) -> SessionRegistry {
    SessionRegistry::new(
        max_sessions,
        ttl,
        Duration::from_secs(20),
        storage.handle(),
    )
    .expect("session registry should be created")
}

fn read_manifest_entry(root: &Path) -> serde_json::Value {
    let manifest = std::fs::read_to_string(root.join("manifest.jsonl"))
        .expect("manifest should be readable");
    let lines = manifest.lines().collect::<Vec<_>>();
    assert_eq!(lines.len(), 1);
    serde_json::from_str(lines[0]).expect("manifest entry should be valid JSON")
}

#[test]
fn parse_page_view_event_parses_session_payload() {
    let payload = encode_page_view_payload(
        1_700_000_000_000,
        123,
        "/pricing",
        Some("https://example.com"),
    );
    let event = parse_page_view_event(&payload).expect("payload should parse");
    assert_eq!(event.event_time_millis, 1_700_000_000_000);
    assert_eq!(event.session_id, 123);
    assert_eq!(event.path, "/pricing");
    assert_eq!(event.referrer.as_deref(), Some("https://example.com"));
}

#[test]
fn parse_page_view_event_requires_session_id() {
    let mut payload = Vec::new();
    payload.extend_from_slice(&1_700_000_000_000i64.to_le_bytes());
    payload.extend_from_slice(&1u16.to_le_bytes());
    payload.push(b'/');
    payload.extend_from_slice(&0u16.to_le_bytes());
    assert!(parse_page_view_event(&payload).is_err());
}

#[test]
fn utc_partition_uses_session_start_date() {
    assert_eq!(
        utc_date_for_test(0).expect("epoch should convert"),
        (1970, 1, 1)
    );
    assert_eq!(
        utc_date_for_test(1_700_000_000_000).expect("timestamp should convert"),
        (2023, 11, 14)
    );
}

#[test]
fn manifest_recovery_truncates_incomplete_tail() {
    let root = test_directory("manifest_repair");
    std::fs::create_dir_all(&root).expect("test root should be created");
    let manifest_path = root.join("manifest.jsonl");
    std::fs::write(&manifest_path, b"{\"complete\":true}\n{\"partial\":")
        .expect("fixture should be written");
    repair_manifest_for_test(&manifest_path).expect("manifest should be repaired");
    assert_eq!(
        std::fs::read(&manifest_path).expect("manifest should be readable"),
        b"{\"complete\":true}\n"
    );
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn cleanup_removes_only_unmanifested_session_files() {
    let root = test_directory("cleanup");
    let session_dir = root.join("sessions/2026/07/17");
    std::fs::create_dir_all(&session_dir).expect("session directory should be created");
    let published = session_dir.join("1.jsonl");
    let orphan = session_dir.join("2.jsonl");
    std::fs::write(&published, b"published\n").expect("published fixture should be written");
    std::fs::write(&orphan, b"orphan\n").expect("orphan fixture should be written");
    std::fs::write(
        root.join("manifest.jsonl"),
        b"{\"relative_path\":\"sessions/2026/07/17/1.jsonl\"}\n",
    )
    .expect("manifest fixture should be written");

    let removed = remove_stale_unmanifested_files(&root, Duration::ZERO)
        .expect("cleanup should succeed");
    assert_eq!(removed, 1);
    assert!(published.exists());
    assert!(!orphan.exists());
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn storage_root_rejects_a_second_ingress_owner() {
    let root = test_directory("lock");
    let mut first = StorageRuntime::open(root.clone()).expect("first owner should acquire lock");
    let second = StorageRuntime::open(root.clone());
    assert!(second.is_err());
    first.shutdown().await.expect("first owner should shut down");
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn http_rejects_payloads_over_one_kibibyte() {
    let root = test_directory("body_limit");
    let mut storage = StorageRuntime::open(root.clone()).expect("storage should open");
    let sessions = create_registry(&storage, 1, Duration::from_secs(60));
    let auth_config = test_auth_config();
    let token = test_write_token(&auth_config);
    let app = build_router(AppState {
        sessions: sessions.clone(),
        auth_config,
    });

    let request = Request::builder()
        .method("POST")
        .uri(format!("/v0/events?access_token={token}"))
        .header("content-type", "application/octet-stream")
        .body(Body::from(vec![0u8; 1025]))
        .expect("request should build");
    let response = app.oneshot(request).await.expect("request should complete");
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);

    let within_limit_request = Request::builder()
        .method("POST")
        .uri(format!("/v0/events?access_token={token}"))
        .header("content-type", "application/octet-stream")
        .body(Body::from(vec![0u8; 1024]))
        .expect("request should build");
    let within_limit_response = build_router(AppState {
        sessions: sessions.clone(),
        auth_config: test_auth_config(),
    })
    .oneshot(within_limit_request)
    .await
    .expect("request should complete");
    assert_eq!(within_limit_response.status(), StatusCode::BAD_REQUEST);

    sessions
        .shutdown(Duration::from_secs(1))
        .await
        .expect("sessions should shut down");
    storage.shutdown().await.expect("storage should shut down");
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn http_rejects_new_session_at_capacity() {
    let root = test_directory("capacity");
    let mut storage = StorageRuntime::open(root.clone()).expect("storage should open");
    let sessions = create_registry(&storage, 1, Duration::from_secs(60));
    let auth_config = test_auth_config();
    let token = test_write_token(&auth_config);
    let app = build_router(AppState {
        sessions: sessions.clone(),
        auth_config,
    });

    let request = || {
        Request::builder()
            .method("POST")
            .uri(format!("/v0/sessions?access_token={token}"))
            .body(Body::empty())
            .expect("request should build")
    };
    assert_eq!(
        app.clone()
            .oneshot(request())
            .await
            .expect("first request should complete")
            .status(),
        StatusCode::OK
    );
    assert_eq!(
        app.oneshot(request())
            .await
            .expect("second request should complete")
            .status(),
        StatusCode::TOO_MANY_REQUESTS
    );

    sessions
        .shutdown(Duration::from_secs(1))
        .await
        .expect("sessions should shut down");
    storage.shutdown().await.expect("storage should shut down");
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn http_page_view_is_published_on_shutdown() {
    let root = test_directory("http_publish");
    let mut storage = StorageRuntime::open(root.clone()).expect("storage should open");
    let sessions = create_registry(&storage, 1, Duration::from_secs(60));
    let auth_config = test_auth_config();
    let token = test_write_token(&auth_config);
    let app = build_router(AppState {
        sessions: sessions.clone(),
        auth_config,
    });

    let create_response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/v0/sessions?access_token={token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("session request should complete");
    assert_eq!(create_response.status(), StatusCode::OK);
    let create_body = to_bytes(create_response.into_body(), 4096)
        .await
        .expect("session response should be readable");
    let create_json: serde_json::Value =
        serde_json::from_slice(&create_body).expect("session response should be JSON");
    assert_eq!(create_json["ttl_seconds"], 60);
    assert_eq!(create_json["heartbeat_interval_seconds"], 20);
    let session_id = create_json["session_id"]
        .as_u64()
        .expect("session id should be present");

    let event_body = wrap_http_event(
        1,
        encode_page_view_payload(
            now_utc_millis(),
            session_id,
            "/from-http",
            Some("https://example.com"),
        ),
    );
    let event_response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/v0/events?access_token={token}"))
                .header("content-type", "application/octet-stream")
                .body(Body::from(event_body))
                .unwrap(),
        )
        .await
        .expect("event request should complete");
    assert_eq!(event_response.status(), StatusCode::ACCEPTED);
    assert!(!root.join("manifest.jsonl").readable_nonempty());

    sessions
        .shutdown(Duration::from_secs(1))
        .await
        .expect("sessions should shut down");
    storage.shutdown().await.expect("storage should shut down");
    let entry = read_manifest_entry(&root);
    let contents = std::fs::read_to_string(
        root.join(entry["relative_path"].as_str().expect("path should exist")),
    )
    .expect("session should be readable");
    assert!(contents.contains("\"path\":\"/from-http\""));
    assert_eq!(contents.lines().count(), 2);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn pings_do_not_fill_the_session_file() {
    let root = test_directory("pings");
    let mut storage = StorageRuntime::open(root.clone()).expect("storage should open");
    let sessions = create_registry(&storage, 2, Duration::from_secs(60));
    let started_at = now_utc_millis();
    let created = sessions
        .create_session(started_at)
        .expect("session should be created");

    sessions
        .ingest_page_view(PageViewEvent {
            event_time_millis: started_at,
            session_id: created.session_id,
            path: "/pricing".to_string(),
            referrer: Some("https://example.com".to_string()),
        })
        .await
        .expect("page view should be accepted");
    for _ in 0..5 {
        sessions
            .keep_alive(KeepAliveEvent {
                event_time_millis: now_utc_millis(),
                session_id: created.session_id,
            })
            .await
            .expect("ping should be accepted");
    }

    assert!(!root.join("manifest.jsonl").readable_nonempty());
    sessions
        .shutdown(Duration::from_secs(1))
        .await
        .expect("sessions should shut down");
    storage.shutdown().await.expect("storage should shut down");

    let entry = read_manifest_entry(&root);
    let relative_path = entry["relative_path"]
        .as_str()
        .expect("manifest should contain path");
    let session_contents = std::fs::read_to_string(root.join(relative_path))
        .expect("session file should be readable");
    let records = session_contents
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("record should be JSON"))
        .collect::<Vec<_>>();
    assert_eq!(records.len(), 2);
    assert_eq!(records[0]["type"], "page_view");
    assert_eq!(records[1]["type"], "session_ended");
    assert!(records[1]["last_activity_at"].as_i64().is_some());
    assert_eq!(records[1]["reason"], "shutdown");
    assert_eq!(
        entry["byte_length"].as_u64(),
        Some(session_contents.len() as u64)
    );
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn ttl_self_closes_and_publishes_session() {
    let root = test_directory("ttl");
    let mut storage = StorageRuntime::open(root.clone()).expect("storage should open");
    let sessions = create_registry(&storage, 1, Duration::from_millis(40));
    sessions
        .create_session(now_utc_millis())
        .expect("session should be created");

    tokio::time::timeout(Duration::from_secs(1), async {
        while sessions.active_count() != 0 {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("session should expire");
    storage.shutdown().await.expect("storage should shut down");

    let entry = read_manifest_entry(&root);
    let contents = std::fs::read_to_string(
        root.join(entry["relative_path"].as_str().expect("path should exist")),
    )
    .expect("session should be readable");
    let ended: serde_json::Value =
        serde_json::from_str(contents.lines().last().expect("session should have a record"))
            .expect("session end should be JSON");
    assert_eq!(ended["type"], "session_ended");
    assert_eq!(ended["reason"], "ttl");
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn repeated_events_spill_without_growing_the_session_buffer() {
    let root = test_directory("spill");
    let mut storage = StorageRuntime::open(root.clone()).expect("storage should open");
    let sessions = create_registry(&storage, 1, Duration::from_secs(60));
    let created = sessions
        .create_session(now_utc_millis())
        .expect("session should be created");
    let path = format!("/{}", "x".repeat(780));

    for _ in 0..360 {
        sessions
            .ingest_page_view(PageViewEvent {
                event_time_millis: now_utc_millis(),
                session_id: created.session_id,
                path: path.clone(),
                referrer: None,
            })
            .await
            .expect("event should be accepted");
    }
    sessions
        .shutdown(Duration::from_secs(2))
        .await
        .expect("sessions should shut down");
    storage.shutdown().await.expect("storage should shut down");

    let entry = read_manifest_entry(&root);
    let session_path = root.join(entry["relative_path"].as_str().expect("path should exist"));
    let metadata = std::fs::metadata(&session_path).expect("session metadata should exist");
    assert!(metadata.len() > SESSION_BUFFER_CAPACITY as u64);
    let contents = std::fs::read_to_string(session_path).expect("session should be valid UTF-8");
    assert_eq!(contents.lines().count(), 361);
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(contents.lines().last().unwrap())
            .expect("last record should be JSON")["type"],
        "session_ended"
    );
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn summary_routes_are_not_part_of_ingress() {
    let root = test_directory("no_reads");
    let mut storage = StorageRuntime::open(root.clone()).expect("storage should open");
    let sessions = create_registry(&storage, 1, Duration::from_secs(60));
    let app = build_router(AppState {
        sessions: sessions.clone(),
        auth_config: test_auth_config(),
    });
    let response = app
        .oneshot(
            Request::builder()
                .uri("/v0/summary?bucket=1h&index=0")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .expect("request should complete");
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let _ = to_bytes(response.into_body(), usize::MAX).await;

    sessions
        .shutdown(Duration::from_secs(1))
        .await
        .expect("sessions should shut down");
    storage.shutdown().await.expect("storage should shut down");
    let _ = std::fs::remove_dir_all(root);
}

#[test]
fn zero_capacity_is_rejected() {
    let runtime = tokio::runtime::Runtime::new().expect("runtime should build");
    runtime.block_on(async {
        let root = test_directory("zero_capacity");
        let mut storage = StorageRuntime::open(root.clone()).expect("storage should open");
        let result = SessionRegistry::new(
            0,
            Duration::from_secs(60),
            Duration::from_secs(20),
            storage.handle(),
        );
        assert!(result.is_err());
        storage.shutdown().await.expect("storage should shut down");
        let _ = std::fs::remove_dir_all(root);
    });
}

trait ReadableNonempty {
    fn readable_nonempty(&self) -> bool;
}

impl ReadableNonempty for PathBuf {
    fn readable_nonempty(&self) -> bool {
        std::fs::metadata(self)
            .map(|metadata| metadata.len() > 0)
            .unwrap_or(false)
    }
}

fn wrap_http_event(event_type: u8, payload: Vec<u8>) -> Vec<u8> {
    let mut wrapped = Vec::with_capacity(payload.len() + 1);
    wrapped.push(event_type);
    wrapped.extend_from_slice(&payload);
    wrapped
}
