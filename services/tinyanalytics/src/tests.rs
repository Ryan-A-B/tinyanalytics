use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use axum::body::{Body, Bytes};
use axum::http::{Request, StatusCode};
use tower::ServiceExt;

use crate::auth::{create_token, AccessScope, AuthConfig};
use crate::httpapi::build_router;
use crate::id::Id128;
use crate::models::{AppState, EventKind, IngressConfig, IngressError};
use crate::parser::{encode_long, parse_stored_event_at, read_long, validate_clock_skew, validate_create_event, validate_event, SessionEndReason, StoredEventRef};
use crate::storage::{now_utc_millis, StorageRuntime};
use crate::supervisor::{self, SupervisorHandle, SupervisorRuntime};

static COUNTER: AtomicU64 = AtomicU64::new(0);

fn id(value: u8) -> Id128 { let mut bytes = [0; 16]; bytes[15] = value; Id128::from_bytes(bytes).unwrap() }
fn directory(label: &str) -> PathBuf { std::env::temp_dir().join(format!("tinyanalytics_{label}_{}_{}", std::process::id(), COUNTER.fetch_add(1, Ordering::Relaxed))) }
fn config(root: PathBuf, workers: usize) -> IngressConfig {
    IngressConfig { data_dir: root, worker_count: workers, session_buffer_bytes: 256 * 1024, worker_mailbox_capacity: 8, supervisor_request_capacity: 32, worker_event_capacity: 32, max_event_body_bytes: 1024, session_ttl: Duration::from_secs(60), max_clock_skew: Duration::from_secs(120), shutdown_timeout: Duration::from_secs(2) }
}
fn auth() -> AuthConfig { AuthConfig { jwt_secret: "test-secret".into() } }
fn token() -> String { create_token(&auth(), AccessScope::Write, None, 0).unwrap() }
fn encode_string(value: &str, out: &mut Vec<u8>) { encode_long(value.len() as i64, out); out.extend_from_slice(value.as_bytes()); }
fn create_body_with(at: i64, client: Id128, session: Id128, path: &str, referrer: &str, user_agent: &str, language: &str, timezone: &str, device_width: i64, device_height: i64) -> Vec<u8> { let mut out = vec![]; encode_long(at, &mut out); encode_long(1, &mut out); out.extend_from_slice(client.as_bytes()); out.extend_from_slice(session.as_bytes()); encode_string(path, &mut out); encode_string(referrer, &mut out); encode_string(user_agent, &mut out); encode_string(language, &mut out); encode_string(timezone, &mut out); encode_long(device_width, &mut out); encode_long(device_height, &mut out); out }
fn create_body(at: i64, client: Id128, session: Id128) -> Vec<u8> { create_body_with(at, client, session, "/landing?utm_source=test", "https://referrer.example/start", "TinyBrowser/1.0", "en-AU", "Australia/Brisbane", 1440, 900) }
fn page_body(at: i64, path: &str) -> Vec<u8> { let mut out = vec![]; encode_long(at, &mut out); encode_long(3, &mut out); encode_string(path, &mut out); out }
fn end_body(at: i64, reason: SessionEndReason) -> Vec<u8> { let mut out = vec![]; encode_long(at, &mut out); encode_long(2, &mut out); encode_long(reason.code() as i64, &mut out); out }

fn start(root: PathBuf, workers: usize) -> (StorageRuntime, SupervisorHandle, SupervisorRuntime) {
    let storage = StorageRuntime::open(root.clone()).unwrap();
    let cfg = config(root, workers); cfg.validate().unwrap();
    let (handle, runtime) = supervisor::start(&cfg, storage.handle());
    (storage, handle, runtime)
}

fn router(handle: SupervisorHandle) -> axum::Router { build_router(AppState { supervisor: handle, auth_config: auth(), max_event_body_bytes: 1024, max_clock_skew: Duration::from_secs(120) }) }

fn completed(root: &Path) -> Vec<PathBuf> {
    fn visit(path: &Path, found: &mut Vec<PathBuf>) { if let Ok(entries) = std::fs::read_dir(path) { for entry in entries.flatten() { let path = entry.path(); if path.is_dir() { visit(&path, found); } else if path.extension().is_some_and(|v| v == "avro") { found.push(path); } } } }
    let mut found = vec![]; visit(&root.join("sessions"), &mut found); found
}

async fn wait_for_file(root: &Path) { tokio::time::timeout(Duration::from_secs(1), async { while completed(root).is_empty() { tokio::time::sleep(Duration::from_millis(5)).await; } }).await.unwrap(); }

#[test]
fn configuration_rejects_zero_and_overflow() {
    let mut cfg = config(PathBuf::from("unused"), 0); assert!(cfg.validate().is_err());
    cfg.worker_count = usize::MAX; cfg.session_buffer_bytes = 2; assert!(cfg.validate().is_err());
    cfg.worker_count = 1; cfg.session_buffer_bytes = 1; cfg.session_ttl = Duration::ZERO; assert!(cfg.validate().is_err());
}

#[test]
fn clock_skew_accepts_boundary_and_handles_extremes() {
    assert!(validate_clock_skew(120_000, 0, Duration::from_secs(120)).is_ok());
    assert!(validate_clock_skew(120_001, 0, Duration::from_secs(120)).is_err());
    assert!(validate_clock_skew(i64::MIN, i64::MAX, Duration::from_secs(120)).is_err());
}

#[test]
fn wire_validation_preserves_exact_bytes_and_reasons() {
    let now = 1_700_000_000_000;
    let create = Bytes::from(create_body(now, id(1), id(2)));
    let (parsed, validated) = validate_create_event(create.clone(), now, Duration::from_secs(120)).unwrap();
    assert_eq!((parsed.client_id, parsed.session_id), (id(1), id(2)));
    assert_eq!(validated.encoded, create);
    let mut offset = 0;
    assert!(matches!(parse_stored_event_at(&create, &mut offset).unwrap(), StoredEventRef::SessionCreated { path: "/landing?utm_source=test", referrer: Some("https://referrer.example/start"), user_agent: Some("TinyBrowser/1.0"), language: Some("en-AU"), timezone: Some("Australia/Brisbane"), device_width: 1440, device_height: 900, .. }));
    assert_eq!(offset, create.len());
    let page = Bytes::from(page_body(now, "/pricing"));
    assert_eq!(validate_event(page.clone(), now, Duration::from_secs(120)).unwrap().encoded, page);
    assert!(validate_event(Bytes::from(end_body(now, SessionEndReason::Timeout)), now, Duration::from_secs(120)).is_err());
    let mut old_page = page_body(now, "/legacy"); encode_string("", &mut old_page);
    assert!(validate_event(Bytes::from(old_page), now, Duration::from_secs(120)).is_err());
}

#[test]
fn session_created_rejects_invalid_dimensions_and_field_limits() {
    let now = 1_700_000_000_000;
    let validate = |body| validate_create_event(Bytes::from(body), now, Duration::from_secs(120));
    assert!(validate(create_body_with(now, id(1), id(2), "/", "", "", "", "", 0, 0)).is_ok());
    assert!(validate(create_body_with(now, id(1), id(2), "/", "", &"u".repeat(256), &"l".repeat(64), &"t".repeat(64), 65535, 65535)).is_ok());
    assert!(validate(create_body_with(now, id(1), id(2), "", "", "", "", "", 0, 0)).is_err());
    assert!(validate(create_body_with(now, id(1), id(2), "/", "", &"u".repeat(257), "", "", 0, 0)).is_err());
    assert!(validate(create_body_with(now, id(1), id(2), "/", "", "", &"l".repeat(65), "", 0, 0)).is_err());
    assert!(validate(create_body_with(now, id(1), id(2), "/", "", "", "", &"t".repeat(65), 0, 0)).is_err());
    assert!(validate(create_body_with(now, id(1), id(2), "/", "", "", "", "", -1, 0)).is_err());
    assert!(validate(create_body_with(now, id(1), id(2), "/", "", "", "", "", 0, 65536)).is_err());
}

#[test]
fn development_schema_matches_wire_contract() {
    let schema: serde_json::Value = serde_json::from_str(include_str!("../../../docs/events.avsc")).unwrap();
    let details = &schema["fields"][1];
    assert_eq!(details["name"], "details");
    let branches = details["type"].as_array().unwrap();
    assert_eq!(branches[0], "null");
    assert_eq!(branches[1]["name"], "SessionCreated");
    assert_eq!(branches[2]["name"], "SessionEnded");
    assert_eq!(branches[3]["name"], "PageView");

    let session_fields: Vec<_> = branches[1]["fields"].as_array().unwrap().iter()
        .map(|field| field["name"].as_str().unwrap()).collect();
    assert_eq!(session_fields, ["client_id", "session_id", "path", "referrer", "user_agent", "language", "timezone", "device_width", "device_height"]);
    let reasons: Vec<_> = branches[2]["fields"][0]["type"]["symbols"].as_array().unwrap().iter()
        .map(|symbol| symbol.as_str().unwrap()).collect();
    assert_eq!(reasons, ["RESERVED", "TIMEOUT", "VISIBILITY_CHANGE", "PAGE_HIDE", "SHUTDOWN"]);
    let page_fields: Vec<_> = branches[3]["fields"].as_array().unwrap().iter()
        .map(|field| field["name"].as_str().unwrap()).collect();
    assert_eq!(page_fields, ["path"]);
}

#[tokio::test]
async fn startup_lock_then_cleanup_removes_nested_temp() {
    let root = directory("cleanup"); std::fs::create_dir_all(root.join("temp/nested")).unwrap(); std::fs::write(root.join("temp/nested/orphan"), b"x").unwrap();
    let mut first = StorageRuntime::open(root.clone()).unwrap();
    assert!(root.join("temp").is_dir()); assert_eq!(std::fs::read_dir(root.join("temp")).unwrap().count(), 0);
    assert!(StorageRuntime::open(root.clone()).is_err());
    first.shutdown().await.unwrap(); let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn supervisor_exhaustion_idempotence_and_reuse() {
    let root = directory("reuse"); let (mut storage, handle, runtime) = start(root.clone(), 1); let now = now_utc_millis();
    let make = |client, session| { let body = Bytes::from(create_body(now, client, session)); let (_, event) = validate_create_event(body, now, Duration::from_secs(120)).unwrap(); event };
    handle.create_session(id(2), id(1), now, make(id(1), id(2))).await.unwrap();
    handle.create_session(id(2), id(1), now, make(id(1), id(2))).await.unwrap();
    assert_eq!(handle.create_session(id(2), id(3), now, make(id(3), id(2))).await, Err(IngressError::DuplicateSession));
    assert_eq!(handle.create_session(id(4), id(1), now, make(id(1), id(4))).await, Err(IngressError::NoAvailableWorker));
    let terminal = validate_event(Bytes::from(end_body(now, SessionEndReason::PageHide)), now, Duration::from_secs(120)).unwrap();
    handle.event(id(2), terminal).await.unwrap(); wait_for_file(&root).await;
    handle.create_session(id(4), id(1), now, make(id(1), id(4))).await.unwrap();
    runtime.shutdown(&handle).await.unwrap(); storage.shutdown().await.unwrap();
    assert_eq!(completed(&root).len(), 2); let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn client_terminal_is_exactly_last_and_old_close_route_is_absent() {
    let root = directory("publish"); let (mut storage, handle, runtime) = start(root.clone(), 1); let app = router(handle.clone()); let now = now_utc_millis(); let access = token();
    let create = create_body(now, id(10), id(11));
    let response = app.clone().oneshot(Request::post(format!("/sessions?access_token={access}")).body(Body::from(create.clone())).unwrap()).await.unwrap();
    assert_eq!(response.status(), StatusCode::CREATED); assert_eq!(response.headers()["cache-control"], "no-store");
    let page = page_body(now, "/exact");
    assert_eq!(app.clone().oneshot(Request::post(format!("/sessions/{}/events?access_token={access}", id(11))).body(Body::from(page.clone())).unwrap()).await.unwrap().status(), StatusCode::ACCEPTED);
    let terminal = end_body(now, SessionEndReason::PageHide);
    assert_eq!(app.clone().oneshot(Request::post(format!("/sessions/{}/events?access_token={access}", id(11))).body(Body::from(terminal.clone())).unwrap()).await.unwrap().status(), StatusCode::ACCEPTED);
    assert_eq!(app.oneshot(Request::post(format!("/sessions/{}/close?access_token={access}", id(11))).body(Body::empty()).unwrap()).await.unwrap().status(), StatusCode::NOT_FOUND);
    wait_for_file(&root).await; runtime.shutdown(&handle).await.unwrap(); storage.shutdown().await.unwrap();
    let bytes = std::fs::read(&completed(&root)[0]).unwrap(); let mut offset = 0; assert_eq!(read_long(&bytes, &mut offset, "count").unwrap(), 3); let size = read_long(&bytes, &mut offset, "size").unwrap() as usize; assert_eq!(size, bytes.len() - offset);
    assert_eq!(&bytes[offset..offset + create.len()], create.as_slice()); offset += create.len(); assert_eq!(&bytes[offset..offset + page.len()], page.as_slice()); offset += page.len(); assert_eq!(&bytes[offset..], terminal.as_slice());
    let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn http_contract_uses_1024_404_503_and_empty_pings() {
    let root = directory("http"); let (mut storage, handle, runtime) = start(root.clone(), 1); let app = router(handle.clone()); let access = token(); let now = now_utc_millis();
    let oversized = app.clone().oneshot(Request::post(format!("/sessions?access_token={access}")).body(Body::from(vec![0; 1025])).unwrap()).await.unwrap(); assert_eq!(oversized.status(), StatusCode::PAYLOAD_TOO_LARGE); assert_eq!(oversized.headers()["cache-control"], "no-store");
    let invalid_at_limit = app.clone().oneshot(Request::post(format!("/sessions?access_token={access}")).body(Body::from(vec![0; 1024])).unwrap()).await.unwrap(); assert_eq!(invalid_at_limit.status(), StatusCode::BAD_REQUEST);
    let create = |session| Request::post(format!("/sessions?access_token={access}")).body(Body::from(create_body(now, id(1), session))).unwrap();
    assert_eq!(app.clone().oneshot(create(id(2))).await.unwrap().status(), StatusCode::CREATED);
    assert_eq!(app.clone().oneshot(create(id(3))).await.unwrap().status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(app.clone().oneshot(Request::post(format!("/sessions/{}/ping?access_token={access}", id(9))).body(Body::empty()).unwrap()).await.unwrap().status(), StatusCode::NOT_FOUND);
    assert_eq!(app.oneshot(Request::post(format!("/sessions/{}/ping?access_token={access}", id(2))).body(Body::from("x")).unwrap()).await.unwrap().status(), StatusCode::BAD_REQUEST);
    runtime.shutdown(&handle).await.unwrap(); storage.shutdown().await.unwrap(); let _ = std::fs::remove_dir_all(root);
}

#[tokio::test]
async fn ttl_and_shutdown_append_server_terminals() {
    let root = directory("terminals"); let mut cfg = config(root.clone(), 1); cfg.session_ttl = Duration::from_millis(20); let mut storage = StorageRuntime::open(root.clone()).unwrap(); let (handle, runtime) = supervisor::start(&cfg, storage.handle()); let now = now_utc_millis();
    let (_, event) = validate_create_event(Bytes::from(create_body(now, id(1), id(2))), now, Duration::from_secs(120)).unwrap(); handle.create_session(id(2), id(1), now, event).await.unwrap(); wait_for_file(&root).await;
    runtime.shutdown(&handle).await.unwrap(); storage.shutdown().await.unwrap(); let bytes = std::fs::read(&completed(&root)[0]).unwrap(); let mut offset = 0; read_long(&bytes, &mut offset, "count").unwrap(); read_long(&bytes, &mut offset, "size").unwrap();
    assert!(matches!(parse_stored_event_at(&bytes, &mut offset).unwrap(), StoredEventRef::SessionCreated { session_id, .. } if session_id == id(2)));
    assert!(matches!(parse_stored_event_at(&bytes, &mut offset).unwrap(), StoredEventRef::SessionEnded { reason: SessionEndReason::Timeout, .. })); let _ = std::fs::remove_dir_all(root);
}

#[test]
fn event_kind_is_not_needed_to_route_bytes() { let event = crate::models::ValidatedEvent { kind: EventKind::PageView, encoded: Bytes::from_static(b"opaque") }; assert_eq!(event.encoded, b"opaque"[..]); }

#[test]
fn abandonment_removes_temp_files_and_retains_buffer() {
    let root = directory("buffer_identity");
    let runtime = StorageRuntime::open(root.clone()).unwrap();
    let mut journal = runtime.handle().create_journal(8);
    let identity = journal.buffer_identity();
    let session_id = id(1);
    let spool_path = root.join("temp").join(format!("{session_id}.events"));
    let publishing_path = root.join("temp").join(format!("{session_id}.block"));
    journal.reset(session_id, 0).unwrap();
    journal.append_event(&[7; 16]).unwrap();
    std::fs::write(&publishing_path, b"partial block").unwrap();
    assert!(spool_path.exists());
    assert!(publishing_path.exists());
    journal.abandon();
    assert!(!spool_path.exists());
    assert!(!publishing_path.exists());
    assert_eq!(journal.buffer_identity(), identity);
    drop(runtime); let _ = std::fs::remove_dir_all(root);
}

#[test]
fn utc_partition_uses_server_start_time() {
    assert_eq!(crate::storage::utc_path_parts_for_test(1_700_000_000_000).unwrap(), (2023, 11, 14, 22, 13, 20));
}
