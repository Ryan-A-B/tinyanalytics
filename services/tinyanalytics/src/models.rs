use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

use crate::auth::AuthConfig;

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) worker_sender: mpsc::Sender<WorkerMessage>,
    pub(crate) auth_config: AuthConfig,
}

#[derive(Debug)]
pub(crate) struct PageViewEvent {
    pub(crate) event_time_millis: i64,
    pub(crate) session_id: Option<u64>,
    pub(crate) path: String,
    pub(crate) referrer: Option<String>,
}

#[derive(Debug)]
pub(crate) struct KeepAliveEvent {
    pub(crate) event_time_millis: i64,
    pub(crate) session_id: u64,
}

#[derive(Debug)]
pub(crate) enum IngestEvent {
    PageView(PageViewEvent),
    KeepAlive(KeepAliveEvent),
}

#[derive(Clone, Copy, Debug, Eq, Hash, PartialEq)]
pub(crate) struct HashLenKey {
    pub(crate) hash: u64,
    pub(crate) len: u16,
}

#[derive(Debug)]
pub(crate) struct Summary {
    pub(crate) total_page_views: u64,
    pub(crate) pages: BTreeMap<String, u64>,
    pub(crate) total_visits: u64,
    pub(crate) avg_visit_duration_seconds: f64,
    pub(crate) bounce_rate: f64,
    pub(crate) sessions_by_referrer: BTreeMap<String, u64>,
    pub(crate) sessions_by_entry_page: BTreeMap<String, u64>,
}

#[derive(Debug)]
pub(crate) enum WorkerMessage {
    CreateSession {
        event_time_millis: i64,
        respond_to: oneshot::Sender<Result<CreateSessionOutput, String>>,
    },
    KeepAlive {
        event: KeepAliveEvent,
        respond_to: oneshot::Sender<Result<KeepAliveOutput, String>>,
    },
    Ingest {
        event: PageViewEvent,
        respond_to: oneshot::Sender<Result<(), String>>,
    },
    GetSummary {
        bucket_start_millis: i64,
        respond_to: oneshot::Sender<Result<Summary, String>>,
    },
}

#[derive(Debug)]
pub(crate) struct CurrentBucketState {
    pub(crate) bucket_start_millis: i64,
    pub(crate) total_page_views: u64,
    pub(crate) pages: HashMap<HashLenKey, u64>,
    pub(crate) total_visits: u64,
    pub(crate) completed_visits: u64,
    pub(crate) total_visit_duration_seconds: u64,
    pub(crate) bounce_visits: u64,
    pub(crate) direct_sessions: u64,
    pub(crate) sessions_by_referrer: HashMap<HashLenKey, u64>,
    pub(crate) sessions_by_entry_page: HashMap<HashLenKey, u64>,
}

#[derive(Debug)]
pub(crate) struct SessionSlot {
    pub(crate) in_use: bool,
    pub(crate) session_id: u64,
    pub(crate) started_at_millis: i64,
    pub(crate) last_seen_millis: i64,
    pub(crate) expires_at_millis: i64,
    pub(crate) page_view_count: u8,
    pub(crate) visit_counted: bool,
    pub(crate) entry_page_key: Option<HashLenKey>,
    pub(crate) entry_referrer_key: Option<HashLenKey>,
}

#[derive(Debug)]
pub(crate) struct SessionStore {
    pub(crate) ttl_millis: i64,
    pub(crate) slots: Vec<SessionSlot>,
    pub(crate) free_slot_indices: Vec<usize>,
    pub(crate) session_to_slot_index: HashMap<u64, usize>,
}

#[derive(Serialize)]
pub(crate) struct SessionCreateResponse {
    pub(crate) session_id: u64,
    pub(crate) expires_at_millis: i64,
    pub(crate) ttl_seconds: i64,
    pub(crate) heartbeat_interval_seconds: i64,
}

#[derive(Serialize)]
pub(crate) struct KeepAliveResponse {
    pub(crate) session_id: u64,
    pub(crate) expires_at_millis: i64,
}

#[derive(Debug)]
pub(crate) struct CreateSessionOutput {
    pub(crate) session_id: u64,
    pub(crate) expires_at_millis: i64,
    pub(crate) ttl_seconds: i64,
    pub(crate) heartbeat_interval_seconds: i64,
}

#[derive(Debug)]
pub(crate) struct KeepAliveOutput {
    pub(crate) session_id: u64,
    pub(crate) expires_at_millis: i64,
}

#[derive(Debug)]
pub(crate) struct TouchSessionOutput {
    pub(crate) new_visit_counted: bool,
    pub(crate) entry_page_key: Option<HashLenKey>,
    pub(crate) entry_referrer_key: Option<HashLenKey>,
}

#[derive(Deserialize)]
pub(crate) struct SummaryQuery {
    pub(crate) bucket: String,
    pub(crate) index: i32,
    pub(crate) access_token: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct SummaryRangeQuery {
    pub(crate) bucket: String,
    pub(crate) start_index: Option<i32>,
    pub(crate) end_index: Option<i32>,
    pub(crate) preset: Option<String>,
    pub(crate) access_token: Option<String>,
}

#[derive(Deserialize)]
pub(crate) struct AccessTokenQuery {
    pub(crate) access_token: Option<String>,
}

pub(crate) struct RunWorkerConfig {
    pub(crate) max_sessions: usize,
    pub(crate) session_ttl_seconds: i64,
}

#[derive(Serialize)]
pub(crate) struct SummaryResponse {
    pub(crate) total_page_views: u64,
    pub(crate) pages: BTreeMap<String, u64>,
    pub(crate) total_visits: u64,
    pub(crate) avg_visit_duration_seconds: f64,
    pub(crate) bounce_rate: f64,
    pub(crate) sessions_by_referrer: BTreeMap<String, u64>,
    pub(crate) sessions_by_entry_page: BTreeMap<String, u64>,
}

#[derive(Serialize)]
pub(crate) struct SummaryRangeBucketResponse {
    pub(crate) index: i32,
    pub(crate) bucket_start_millis: i64,
    pub(crate) total_page_views: u64,
    pub(crate) pages: BTreeMap<String, u64>,
    pub(crate) total_visits: u64,
    pub(crate) avg_visit_duration_seconds: f64,
    pub(crate) bounce_rate: f64,
    pub(crate) sessions_by_referrer: BTreeMap<String, u64>,
    pub(crate) sessions_by_entry_page: BTreeMap<String, u64>,
}

#[derive(Serialize)]
pub(crate) struct SummaryRangeResponse {
    pub(crate) bucket: String,
    pub(crate) start_index: i32,
    pub(crate) end_index: i32,
    pub(crate) buckets: Vec<SummaryRangeBucketResponse>,
}
