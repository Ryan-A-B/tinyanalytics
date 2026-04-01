use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;

use rusqlite::Connection;
use tokio::sync::{mpsc, oneshot};

use crate::models::{CurrentBucketState, RunWorkerConfig, SessionStore, WorkerMessage};
use crate::session::{create_session, expire_sessions, keepalive_session, new_session_store, touch_session};
use crate::storage::{
    floor_to_hour_bucket_start, flush_current_bucket, hash_len_key, increment_bucket_counts, initialize_schema,
    summary_for_current_bucket, summary_for_historical_bucket, upsert_dictionary_value,
};

pub(crate) async fn run_worker(
    mut worker_receiver: mpsc::Receiver<WorkerMessage>,
    db_path: String,
    config: RunWorkerConfig,
    startup_ready: Option<oneshot::Sender<Result<(), String>>>,
) -> Result<(), String> {
    let mut connection = match initialize_connection(&db_path) {
        Ok(connection) => connection,
        Err(error) => {
            signal_worker_ready(startup_ready, Err(error.clone()));
            return Err(error);
        }
    };
    signal_worker_ready(startup_ready, Ok(()));

    let now_millis = crate::storage::now_utc_millis();
    let mut current_bucket_state = CurrentBucketState {
        bucket_start_millis: floor_to_hour_bucket_start(now_millis),
        total_page_views: 0,
        pages: HashMap::new(),
        total_visits: 0,
        completed_visits: 0,
        total_visit_duration_seconds: 0,
        bounce_visits: 0,
        direct_sessions: 0,
        sessions_by_referrer: HashMap::new(),
        sessions_by_entry_page: HashMap::new(),
    };
    let mut session_store = new_session_store(config.max_sessions, config.session_ttl_seconds * 1000);

    let mut flush_interval = tokio::time::interval(Duration::from_secs(5));
    flush_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    loop {
        tokio::select! {
            maybe_message = worker_receiver.recv() => {
                match maybe_message {
                    Some(message) => {
                        let now_millis = crate::storage::now_utc_millis();
                        let now_bucket_start = floor_to_hour_bucket_start(now_millis);
                        if let Err(error_message) = rotate_bucket_if_needed(&mut connection, &mut current_bucket_state, now_bucket_start) {
                            eprintln!("failed rotating bucket: {error_message}");
                        }
                        if let Err(error_message) = expire_sessions(&mut current_bucket_state, &mut session_store, now_millis) {
                            eprintln!("failed expiring sessions: {error_message}");
                        }
                        handle_worker_message(
                            &mut connection,
                            &mut current_bucket_state,
                            &mut session_store,
                            message,
                        );
                    }
                    None => {
                        let _ = flush_current_bucket(&mut connection, &current_bucket_state);
                        break;
                    }
                }
            }
            _ = flush_interval.tick() => {
                let now_millis = crate::storage::now_utc_millis();
                let now_bucket_start = floor_to_hour_bucket_start(now_millis);
                if let Err(error_message) = rotate_bucket_if_needed(&mut connection, &mut current_bucket_state, now_bucket_start) {
                    eprintln!("failed rotating bucket: {error_message}");
                }
                if let Err(error_message) = expire_sessions(&mut current_bucket_state, &mut session_store, now_millis) {
                    eprintln!("failed expiring sessions: {error_message}");
                }
                if let Err(error_message) = flush_current_bucket(&mut connection, &current_bucket_state) {
                    eprintln!("failed flushing current bucket: {error_message}");
                }
            }
        }
    }

    Ok(())
}

fn initialize_connection(db_path: &str) -> Result<Connection, String> {
    ensure_db_parent_dir(db_path)?;

    let mut connection = Connection::open(db_path)
        .map_err(|error| format!("failed to open sqlite connection at {db_path}: {error}"))?;
    initialize_schema(&mut connection).map_err(|error| format!("failed to initialize schema: {error}"))?;
    Ok(connection)
}

fn ensure_db_parent_dir(db_path: &str) -> Result<(), String> {
    let Some(parent_dir) = Path::new(db_path).parent() else {
        return Ok(());
    };
    if parent_dir.as_os_str().is_empty() {
        return Ok(());
    }

    std::fs::create_dir_all(parent_dir)
        .map_err(|error| format!("unable to create parent directory {}: {error}", parent_dir.display()))
}

fn signal_worker_ready(startup_ready: Option<oneshot::Sender<Result<(), String>>>, result: Result<(), String>) {
    if let Some(sender) = startup_ready {
        let _ = sender.send(result);
    }
}

fn handle_worker_message(
    connection: &mut Connection,
    current_bucket_state: &mut CurrentBucketState,
    session_store: &mut SessionStore,
    message: WorkerMessage,
) {
    match message {
        WorkerMessage::CreateSession {
            event_time_millis,
            respond_to,
        } => {
            let result = create_session(current_bucket_state, session_store, event_time_millis);
            let _ = respond_to.send(result);
        }
        WorkerMessage::KeepAlive { event, respond_to } => {
            let result = keepalive_session(session_store, event);
            let _ = respond_to.send(result);
        }
        WorkerMessage::Ingest { event, respond_to } => {
            let result = ingest_page_view(connection, current_bucket_state, session_store, event);
            let _ = respond_to.send(result);
        }
        WorkerMessage::GetSummary {
            bucket_start_millis,
            respond_to,
        } => {
            let result = if bucket_start_millis == current_bucket_state.bucket_start_millis {
                summary_for_current_bucket(connection, current_bucket_state)
            } else {
                summary_for_historical_bucket(connection, bucket_start_millis)
            };
            let _ = respond_to.send(result);
        }
    }
}

pub(crate) fn ingest_page_view(
    connection: &mut Connection,
    current_bucket_state: &mut CurrentBucketState,
    session_store: &mut SessionStore,
    event: crate::models::PageViewEvent,
) -> Result<(), String> {
    let path_key = hash_len_key(&event.path);
    let referrer_key = event.referrer.as_ref().map(|value| hash_len_key(value));

    if let Some(session_id) = event.session_id {
        let touch_output = touch_session(
            session_store,
            session_id,
            event.event_time_millis,
            true,
            Some(path_key),
            referrer_key,
        )?;
        if touch_output.new_visit_counted {
            current_bucket_state.total_visits = current_bucket_state.total_visits.saturating_add(1);
            if let Some(entry_page_key) = touch_output.entry_page_key {
                let entry_page_count = current_bucket_state
                    .sessions_by_entry_page
                    .entry(entry_page_key)
                    .or_insert(0);
                *entry_page_count = entry_page_count.saturating_add(1);
            }
            if let Some(entry_referrer_key) = touch_output.entry_referrer_key {
                let referrer_count = current_bucket_state
                    .sessions_by_referrer
                    .entry(entry_referrer_key)
                    .or_insert(0);
                *referrer_count = referrer_count.saturating_add(1);
            } else {
                current_bucket_state.direct_sessions = current_bucket_state.direct_sessions.saturating_add(1);
            }
        }
    }

    upsert_dictionary_value(connection, path_key, &event.path)?;
    if let Some(referrer_value) = event.referrer.as_ref() {
        if let Some(key) = referrer_key {
            upsert_dictionary_value(connection, key, referrer_value)?;
        }
    }

    let event_bucket_start = floor_to_hour_bucket_start(event.event_time_millis);

    if event_bucket_start == current_bucket_state.bucket_start_millis {
        current_bucket_state.total_page_views = current_bucket_state.total_page_views.saturating_add(1);
        let page_count = current_bucket_state.pages.entry(path_key).or_insert(0);
        *page_count = page_count.saturating_add(1);
        return Ok(());
    }

    increment_bucket_counts(connection, event_bucket_start, path_key)
}

fn rotate_bucket_if_needed(
    connection: &mut Connection,
    current_bucket_state: &mut CurrentBucketState,
    now_bucket_start: i64,
) -> Result<(), String> {
    if now_bucket_start == current_bucket_state.bucket_start_millis {
        return Ok(());
    }

    flush_current_bucket(connection, current_bucket_state)?;

    current_bucket_state.bucket_start_millis = now_bucket_start;
    current_bucket_state.total_page_views = 0;
    current_bucket_state.pages.clear();
    current_bucket_state.total_visits = 0;
    current_bucket_state.completed_visits = 0;
    current_bucket_state.total_visit_duration_seconds = 0;
    current_bucket_state.bounce_visits = 0;
    current_bucket_state.direct_sessions = 0;
    current_bucket_state.sessions_by_referrer.clear();
    current_bucket_state.sessions_by_entry_page.clear();

    Ok(())
}
