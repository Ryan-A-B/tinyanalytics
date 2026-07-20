use std::fs::OpenOptions;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::body::{to_bytes, Body, Bytes};
use axum::http::{Request, StatusCode};
use fs2::FileExt;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tower::ServiceExt;

use crate::auth::{create_token, AccessScope, AuthConfig};
use crate::httpapi::build_router;
use crate::models::AppState;
use crate::parser::{parse_event_at, read_long, validate_event};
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
    encode_long(0, &mut payload);
    encode_string(path_bytes, &mut payload);
    encode_string(referrer_bytes, &mut payload);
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
            } else if path.extension().and_then(|value| value.to_str()) == Some("avro") {
                files.push(path);
            }
        }
    }

    let mut files = Vec::new();
    visit(&root.join("sessions"), &mut files);
    files.sort();
    files
}

fn read_only_completed_session(root: &Path) -> (PathBuf, Vec<u8>) {
    let files = completed_session_files(root);
    assert_eq!(files.len(), 1);
    let contents = std::fs::read(&files[0]).expect("session should be readable");
    (files[0].clone(), contents)
}

fn decode_block_header(contents: &[u8]) -> (usize, usize, usize) {
    let mut offset = 0usize;
    let object_count = read_long(contents, &mut offset, "object_count")
        .expect("object count should decode");
    let payload_size =
        read_long(contents, &mut offset, "payload_size").expect("payload size should decode");
    assert!(object_count >= 0);
    assert!(payload_size >= 0);
    (object_count as usize, payload_size as usize, offset)
}

#[test]
fn event_validation_borrows_page_view_fields() {
    let payload = encode_page_view_payload(
        1_700_000_000_000,
        "/pricing",
        Some("https://example.com"),
    );
    let event = validate_event(&payload).expect("payload should parse");
    assert_eq!(event.event_time_millis, 1_700_000_000_000);
    assert_eq!(event.path, "/pricing");
    assert_eq!(event.referrer, Some("https://example.com"));
}

#[test]
fn event_validation_requires_event_time() {
    assert!(validate_event(&[]).is_err());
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
        let mut offset = 0usize;
        assert_eq!(
            read_long(encoded, &mut offset, "value").expect("long should decode"),
            expected
        );
        assert_eq!(offset, encoded.len());
    }
    let mut offset = 0usize;
    assert!(read_long(&[0x80; 10], &mut offset, "value").is_err());
}

#[test]
fn avro_like_string_length_uses_a_long_prefix() {
    let path = format!("/{}", "x".repeat(127));
    let payload = encode_page_view_payload(0, &path, None);
    assert_eq!(&payload[..4], &[0x00, 0x00, 0x80, 0x02]);
    let event = validate_event(&payload).expect("payload should parse");
    assert_eq!(event.path, path);
    assert!(validate_event(&[0x00, 0x00, 0x01]).is_err());
}

#[test]
fn page_view_is_union_branch_zero_after_timestamp() {
    let page_view = encode_page_view_payload(1, "/", None);
    assert_eq!(&page_view[..2], &[0x02, 0x00]);
    assert!(validate_event(&page_view).is_ok());

    let mut unsupported = Vec::new();
    encode_long(1, &mut unsupported);
    encode_long(1, &mut unsupported);
    assert!(validate_event(&unsupported).is_err());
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
    let published = session_dir.join("T120000-1.avro");
    let orphan = temporary_dir.join("2.events");
    let active_path = temporary_dir.join("3.block");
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

    let event_body = encode_page_view_payload(
        now_utc_millis(),
        "/from-http",
        Some("https://example.com"),
    );
    let event_response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!(
                    "/sessions/{session_id}/events?access_token={token}"
                ))
                .header("content-type", "application/octet-stream")
                .body(Body::from(event_body.clone()))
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
            name.starts_with('T') && name.ends_with(&format!("-{session_id}.avro"))
        }));
    let (object_count, payload_size, payload_offset) = decode_block_header(&contents);
    assert_eq!(object_count, 1);
    assert_eq!(payload_size, event_body.len());
    assert_eq!(&contents[payload_offset..], event_body.as_slice());
    let event = validate_event(&contents[payload_offset..]).expect("stored event should validate");
    assert_eq!(event.path, "/from-http");
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn randomized_http_events_round_trip_without_transforming_block_objects() {
    let root = test_directory("randomized_http_block_round_trip");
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
        if rng.gen_ratio(1, 5) {
            ping_count = ping_count.saturating_add(1);
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(format!(
                            "/sessions/{session_id}/ping?access_token={token}"
                        ))
                        .body(Body::empty())
                        .expect("ping request should build"),
                )
                .await
                .expect("ping request should complete");
            assert_eq!(response.status(), StatusCode::OK);
        } else {
            let event_time = 1_800_000_000_000i64 + rng.gen_range(0..1_000_000i64);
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
            let response = app
                .clone()
                .oneshot(
                    Request::builder()
                        .method("POST")
                        .uri(format!(
                            "/sessions/{session_id}/events?access_token={token}"
                        ))
                        .header("content-type", "application/octet-stream")
                        .body(Body::from(payload.clone()))
                        .expect("event request should build"),
                )
                .await
                .expect("event request should complete");
            assert_eq!(response.status(), StatusCode::ACCEPTED);
            expected_page_views.push((event_time, path, referrer, payload));
        }
    }
    assert!(ping_count > 0);
    assert!(!expected_page_views.is_empty());

    sessions
        .shutdown(Duration::from_secs(2))
        .await
        .expect("sessions should shut down");
    storage.shutdown().await.expect("storage should shut down");

    let (_, contents) = read_only_completed_session(&root);
    let (object_count, payload_size, payload_offset) = decode_block_header(&contents);
    assert_eq!(object_count, expected_page_views.len());
    let expected_payload_size = expected_page_views
        .iter()
        .map(|(_, _, _, encoded)| encoded.len())
        .sum::<usize>();
    assert_eq!(payload_size, expected_payload_size);
    assert_eq!(contents.len() - payload_offset, expected_payload_size);

    let expected_bytes = expected_page_views
        .iter()
        .flat_map(|(_, _, _, encoded)| encoded.iter().copied())
        .collect::<Vec<_>>();
    assert_eq!(&contents[payload_offset..], expected_bytes.as_slice());

    let mut event_offset = payload_offset;
    for (expected_time, expected_path, expected_referrer, _) in &expected_page_views {
        let event = parse_event_at(&contents, &mut event_offset)
            .expect("stored event should decode from block");
        assert_eq!(event.event_time_millis, *expected_time);
        assert_eq!(event.path, expected_path.as_str());
        match expected_referrer {
            Some(referrer) => assert_eq!(event.referrer, Some(referrer.as_str())),
            None => assert_eq!(event.referrer, None),
        }
    }
    assert_eq!(event_offset, contents.len());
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

    let encoded_event = encode_page_view_payload(
        started_at,
        "/pricing",
        Some("https://example.com"),
    );
    sessions
        .ingest_event(created.session_id, Bytes::from(encoded_event.clone()))
        .await
        .expect("page view should be accepted");
    for _ in 0..5 {
        sessions
            .keep_alive(created.session_id)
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
    let (object_count, payload_size, payload_offset) = decode_block_header(&session_contents);
    assert_eq!(object_count, 1);
    assert_eq!(payload_size, encoded_event.len());
    assert_eq!(&session_contents[payload_offset..], encoded_event.as_slice());
    assert_eq!(
        std::fs::metadata(session_path)
            .expect("session metadata should exist")
            .len(),
        session_contents.len() as u64,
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
    let (object_count, payload_size, payload_offset) = decode_block_header(&contents);
    assert_eq!(object_count, 0);
    assert_eq!(payload_size, 0);
    assert_eq!(payload_offset, contents.len());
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
    let encoded_event = encode_page_view_payload(now_utc_millis(), &path, None);

    for _ in 0..360 {
        sessions
            .ingest_event(created.session_id, Bytes::from(encoded_event.clone()))
            .await
            .expect("event should be accepted");
    }
    let temporary_path = root
        .join("temp")
        .join(format!("{}.events", created.session_id));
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
            "sessions/2023/11/14/T221320-{}.avro",
            created.session_id
        ))
    );
    let metadata = std::fs::metadata(&session_path).expect("session metadata should exist");
    assert!(metadata.len() > SESSION_BUFFER_CAPACITY as u64);
    let (object_count, payload_size, payload_offset) = decode_block_header(&contents);
    assert_eq!(object_count, 360);
    assert_eq!(payload_size, encoded_event.len() * 360);
    assert_eq!(contents.len() - payload_offset, payload_size);
    for event in contents[payload_offset..].chunks_exact(encoded_event.len()) {
        assert_eq!(event, encoded_event.as_slice());
    }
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
