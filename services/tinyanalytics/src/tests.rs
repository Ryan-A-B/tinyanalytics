use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use fs2::FileExt;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tower::ServiceExt;

use crate::auth::{create_token, AccessScope, AuthConfig};
use crate::httpapi::build_router;
use crate::models::{AppState, KeepAliveEvent, PageViewEvent};
use crate::parser::{parse_ingest_event, parse_keepalive_event, parse_page_view_event};
use crate::session::SessionRegistry;
use crate::storage::{
    now_utc_millis, remove_stale_temporary_files, utc_path_parts_for_test, StorageRuntime,
    SESSION_BUFFER_CAPACITY,
};

static TEST_COUNTER: AtomicU64 = AtomicU64::new(0);

fn encode_page_view_payload(
    event_time_millis: i64,
    path: &str,
    referrer: Option<&str>,
) -> Vec<u8> {
    let path_bytes = path.as_bytes();
    let referrer_bytes = referrer.unwrap_or("").as_bytes();
    let mut payload = Vec::with_capacity(24 + path_bytes.len() + referrer_bytes.len());
    encode_long(event_time_millis, &mut payload);
    encode_string(path_bytes, &mut payload);
    encode_string(referrer_bytes, &mut payload);
    payload
}

fn encode_keepalive_payload(event_time_millis: i64) -> Vec<u8> {
    let mut payload = Vec::with_capacity(10);
    encode_long(event_time_millis, &mut payload);
    payload
}

fn encode_long(value: i64, output: &mut Vec<u8>) {
    let mut encoded = (value.wrapping_shl(1) ^ (value >> 63)) as u64;
    while encoded & !0x7f != 0 {
        output.push((encoded as u8 & 0x7f) | 0x80);
        encoded >>= 7;
    }
    output.push(encoded as u8);
}

fn encode_string(value: &[u8], output: &mut Vec<u8>) {
    let length = i64::try_from(value.len()).expect("test string length should fit in long");
    encode_long(length, output);
    output.extend_from_slice(value);
}

fn random_ascii(rng: &mut StdRng, length: usize) -> String {
    const ALPHABET: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789-_";
    (0..length)
        .map(|_| ALPHABET[rng.gen_range(0..ALPHABET.len())] as char)
        .collect()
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

fn completed_session_files(root: &Path) -> Vec<PathBuf> {
    fn visit(directory: &Path, files: &mut Vec<PathBuf>) {
        let entries = match std::fs::read_dir(directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return,
            Err(error) => panic!("failed to read {}: {error}", directory.display()),
        };
        for entry in entries {
            let path = entry.expect("directory entry should be readable").path();
            if path.is_dir() {
                visit(&path, files);
            } else if path.extension().and_then(|value| value.to_str()) == Some("jsonl") {
                files.push(path);
            }
        }
    }

    let mut files = Vec::new();
    visit(&root.join("sessions"), &mut files);
    files.sort();
    files
}

fn read_only_completed_session(root: &Path) -> (PathBuf, String) {
    let files = completed_session_files(root);
    assert_eq!(files.len(), 1);
    let contents = std::fs::read_to_string(&files[0]).expect("session should be readable");
    (files[0].clone(), contents)
}

#[test]
fn parse_page_view_event_uses_session_id_from_route() {
    let payload = encode_page_view_payload(
        1_700_000_000_000,
        "/pricing",
        Some("https://example.com"),
    );
    let event = parse_page_view_event(123, &payload).expect("payload should parse");
    assert_eq!(event.event_time_millis, 1_700_000_000_000);
    assert_eq!(event.session_id, 123);
    assert_eq!(event.path, "/pricing");
    assert_eq!(event.referrer.as_deref(), Some("https://example.com"));
}

#[test]
fn parse_page_view_event_requires_event_time() {
    assert!(parse_page_view_event(123, &[]).is_err());
}

#[test]
fn avro_like_long_decoder_handles_zig_zag_boundaries() {
    let cases = [
        (&[0x00][..], 0),
        (&[0x01][..], -1),
        (&[0x02][..], 1),
        (&[0x03][..], -2),
        (&[0x80, 0x01][..], 64),
    ];
    for (encoded, expected) in cases {
        let event = parse_keepalive_event(123, encoded).expect("long should decode");
        assert_eq!(event.event_time_millis, expected);
    }
    assert!(parse_keepalive_event(123, &[0x80; 10]).is_err());
}

#[test]
fn avro_like_string_length_uses_a_long_prefix() {
    let path = format!("/{}", "x".repeat(127));
    let payload = encode_page_view_payload(0, &path, None);
    assert_eq!(&payload[..3], &[0x00, 0x80, 0x02]);
    let event = parse_page_view_event(123, &payload).expect("payload should parse");
    assert_eq!(event.path, path);
    assert!(parse_page_view_event(123, &[0x00, 0x01]).is_err());
}

#[test]
fn event_type_uses_avro_int_encoding() {
    let event = parse_ingest_event(123, &[0x04, 0x00]).expect("heartbeat should parse");
    assert!(matches!(event, crate::models::IngestEvent::KeepAlive(_)));
    let page_view = wrap_http_event(1, encode_page_view_payload(0, "/", None));
    assert!(parse_ingest_event(123, &page_view).is_ok());
    assert!(parse_ingest_event(123, &[0x01, 0x00]).is_err());
}

#[test]
fn utc_partition_and_filename_use_session_start_time() {
    assert_eq!(
        utc_path_parts_for_test(0).expect("epoch should convert"),
        (1970, 1, 1, 0, 0, 0)
    );
    assert_eq!(
        utc_path_parts_for_test(1_700_000_000_000).expect("timestamp should convert"),
        (2023, 11, 14, 22, 13, 20)
    );
}

#[test]
fn cleanup_removes_only_unlocked_temporary_session_files() {
    let root = test_directory("cleanup");
    let temporary_dir = root.join("temp");
    let session_dir = root.join("sessions/2026/07/17");
    std::fs::create_dir_all(&temporary_dir).expect("temporary directory should be created");
    std::fs::create_dir_all(&session_dir).expect("session directory should be created");
    let published = session_dir.join("T120000-1.jsonl");
    let orphan = temporary_dir.join("2.jsonl");
    let active_path = temporary_dir.join("3.jsonl");
    std::fs::write(&published, b"published\n").expect("published fixture should be written");
    std::fs::write(&orphan, b"orphan\n").expect("orphan fixture should be written");
    std::fs::write(&active_path, b"active\n").expect("active fixture should be written");
    let active_file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&active_path)
        .expect("active fixture should open");
    active_file
        .try_lock_exclusive()
        .expect("active fixture should lock");

    let removed = remove_stale_temporary_files(&root, Duration::ZERO)
        .expect("cleanup should succeed");
    assert_eq!(removed, 1);
    assert!(published.exists());
    assert!(!orphan.exists());
    assert!(active_path.exists());
    FileExt::unlock(&active_file).expect("active fixture should unlock");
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
        .uri(format!("/sessions/123/events?access_token={token}"))
        .header("content-type", "application/octet-stream")
        .body(Body::from(vec![0u8; 1025]))
        .expect("request should build");
    let response = app.oneshot(request).await.expect("request should complete");
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);

    let within_limit_request = Request::builder()
        .method("POST")
        .uri(format!("/sessions/123/events?access_token={token}"))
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
            .uri(format!("/sessions?access_token={token}"))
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
                .uri(format!("/sessions?access_token={token}"))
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
            "/from-http",
            Some("https://example.com"),
        ),
    );
    let event_response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/sessions/{session_id}/events?access_token={token}"
                ))
                .header("content-type", "application/octet-stream")
                .body(Body::from(event_body))
                .unwrap(),
        )
        .await
        .expect("event request should complete");
    assert_eq!(event_response.status(), StatusCode::ACCEPTED);
    assert!(completed_session_files(&root).is_empty());

    sessions
        .shutdown(Duration::from_secs(1))
        .await
        .expect("sessions should shut down");
    storage.shutdown().await.expect("storage should shut down");
    let (session_path, contents) = read_only_completed_session(&root);
    assert!(session_path
        .file_name()
        .and_then(|name| name.to_str())
        .is_some_and(|name| {
            name.starts_with('T') && name.ends_with(&format!("-{session_id}.jsonl"))
        }));
    assert!(contents.contains("\"path\":\"/from-http\""));
    assert_eq!(contents.lines().count(), 3);
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn randomized_http_events_round_trip_to_session_jsonl() {
    let root = test_directory("randomized_http_round_trip");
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
                .uri(format!("/sessions?access_token={token}"))
                .body(Body::empty())
                .expect("session request should build"),
        )
        .await
        .expect("session request should complete");
    assert_eq!(create_response.status(), StatusCode::OK);
    let create_body = to_bytes(create_response.into_body(), 4096)
        .await
        .expect("session response should be readable");
    let create_json: serde_json::Value =
        serde_json::from_slice(&create_body).expect("session response should be JSON");
    let session_id = create_json["session_id"]
        .as_u64()
        .expect("session id should be present");

    let mut rng = StdRng::seed_from_u64(0x5449_4e59_414e_414c);
    let mut expected_page_views = Vec::new();
    let mut ping_count = 0usize;
    for _ in 0..256 {
        let event_time = 1_800_000_000_000i64 + rng.gen_range(0..1_000_000i64);
        let (event_type, payload, expected_status) = if rng.gen_ratio(1, 5) {
            ping_count = ping_count.saturating_add(1);
            (2, encode_keepalive_payload(event_time), StatusCode::OK)
        } else {
            let path_length = rng.gen_range(1..=240);
            let path = format!("/{}", random_ascii(&mut rng, path_length));
            let referrer = if rng.gen_bool(0.6) {
                let referrer_length = rng.gen_range(1..=180);
                Some(format!(
                    "https://ref.example/{}",
                    random_ascii(&mut rng, referrer_length)
                ))
            } else {
                None
            };
            let payload = encode_page_view_payload(event_time, &path, referrer.as_deref());
            expected_page_views.push((event_time, path, referrer));
            (1, payload, StatusCode::ACCEPTED)
        };

        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!(
                        "/sessions/{session_id}/events?access_token={token}"
                    ))
                    .header("content-type", "application/octet-stream")
                    .body(Body::from(wrap_http_event(event_type, payload)))
                    .expect("event request should build"),
            )
            .await
            .expect("event request should complete");
        assert_eq!(response.status(), expected_status);
    }
    assert!(ping_count > 0);
    assert!(!expected_page_views.is_empty());

    sessions
        .shutdown(Duration::from_secs(2))
        .await
        .expect("sessions should shut down");
    storage.shutdown().await.expect("storage should shut down");

    let (_, contents) = read_only_completed_session(&root);
    let records = contents
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("record should be JSON"))
        .collect::<Vec<_>>();
    assert_eq!(records.len(), expected_page_views.len() + 2);
    assert_eq!(records[0]["type"], "session_started");
    assert_eq!(records[0]["session_id"], session_id);

    for (index, (expected_time, expected_path, expected_referrer)) in
        expected_page_views.iter().enumerate()
    {
        let record = &records[index + 1];
        assert_eq!(record["type"], "page_view");
        assert_eq!(record["ingestion_sequence"], (index + 1) as u64);
        assert_eq!(record["event_time"], *expected_time);
        assert_eq!(record["path"], expected_path.as_str());
        match expected_referrer {
            Some(referrer) => assert_eq!(record["referrer"], referrer.as_str()),
            None => assert!(record["referrer"].is_null()),
        }
    }

    let ended = records.last().expect("session should end");
    assert_eq!(ended["type"], "session_ended");
    assert_eq!(
        ended["ingestion_sequence"],
        (expected_page_views.len() + 1) as u64
    );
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

    assert!(completed_session_files(&root).is_empty());
    sessions
        .shutdown(Duration::from_secs(1))
        .await
        .expect("sessions should shut down");
    storage.shutdown().await.expect("storage should shut down");

    let (session_path, session_contents) = read_only_completed_session(&root);
    let records = session_contents
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).expect("record should be JSON"))
        .collect::<Vec<_>>();
    assert_eq!(records.len(), 3);
    assert_eq!(records[0]["type"], "session_started");
    assert_eq!(records[0]["session_id"], created.session_id);
    assert_eq!(records[0]["started_at"], started_at);
    assert_eq!(records[1]["type"], "page_view");
    assert_eq!(records[2]["type"], "session_ended");
    assert!(records[2]["last_activity_at"].as_i64().is_some());
    assert_eq!(records[2]["reason"], "shutdown");
    assert_eq!(
        std::fs::metadata(session_path)
            .expect("session metadata should exist")
            .len(),
        session_contents.len() as u64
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

    let (_, contents) = read_only_completed_session(&root);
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
    let started_at = 1_700_000_000_000;
    let created = sessions
        .create_session(started_at)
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
    let temporary_path = root
        .join("temp")
        .join(format!("{}.jsonl", created.session_id));
    assert!(temporary_path.exists());
    assert!(completed_session_files(&root).is_empty());

    sessions
        .shutdown(Duration::from_secs(2))
        .await
        .expect("sessions should shut down");
    storage.shutdown().await.expect("storage should shut down");

    let (session_path, contents) = read_only_completed_session(&root);
    assert!(!temporary_path.exists());
    assert_eq!(
        session_path.strip_prefix(&root).expect("path should be relative"),
        Path::new(&format!(
            "sessions/2023/11/14/T221320-{}.jsonl",
            created.session_id
        ))
    );
    let metadata = std::fs::metadata(&session_path).expect("session metadata should exist");
    assert!(metadata.len() > SESSION_BUFFER_CAPACITY as u64);
    assert_eq!(contents.lines().count(), 362);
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

fn wrap_http_event(event_type: i32, payload: Vec<u8>) -> Vec<u8> {
    let mut wrapped = Vec::with_capacity(payload.len() + 5);
    encode_long(i64::from(event_type), &mut wrapped);
    wrapped.extend_from_slice(&payload);
    wrapped
}
