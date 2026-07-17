use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use rand::random;
use serde::Serialize;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, oneshot, Notify};
use tokio::time::{Instant, Sleep};

use crate::models::{
    CreateSessionOutput, KeepAliveEvent, KeepAliveOutput, PageViewEvent,
};
use crate::storage::{now_utc_millis, SessionJournal, StorageHandle};

const SESSION_CHANNEL_CAPACITY: usize = 8;
const SCHEMA_VERSION: u8 = 1;
const MAX_SAFE_JAVASCRIPT_INTEGER: u64 = (1u64 << 53) - 1;

#[derive(Clone)]
pub(crate) struct SessionRegistry {
    inner: Arc<RegistryInner>,
}

struct RegistryInner {
    state: Mutex<RegistryState>,
    storage: StorageHandle,
    ttl: Duration,
    heartbeat_interval: Duration,
    session_closed: Notify,
}

struct RegistryState {
    accepting: bool,
    max_sessions: usize,
    active_slots: usize,
    sessions: HashMap<u64, mpsc::Sender<SessionCommand>>,
}

enum SessionCommand {
    PageView {
        event: PageViewEvent,
        respond_to: oneshot::Sender<Result<(), String>>,
    },
    Ping {
        event: KeepAliveEvent,
        respond_to: oneshot::Sender<Result<KeepAliveOutput, String>>,
    },
    Shutdown,
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum CreateSessionError {
    Capacity,
    Unavailable,
    IdGeneration,
    Storage(String),
}

#[derive(Debug, Eq, PartialEq)]
pub(crate) enum RouteError {
    NotFound,
    Full,
    Failed(String),
}

#[derive(Serialize)]
struct SessionStartedRecord {
    schema_version: u8,
    #[serde(rename = "type")]
    record_type: &'static str,
    event_time: i64,
    ingestion_sequence: u64,
    session_id: u64,
    started_at: i64,
}

#[derive(Serialize)]
struct PageViewRecord<'a> {
    schema_version: u8,
    #[serde(rename = "type")]
    record_type: &'static str,
    event_time: i64,
    ingestion_sequence: u64,
    path: &'a str,
    referrer: Option<&'a str>,
}

#[derive(Serialize)]
struct SessionEndedRecord {
    schema_version: u8,
    #[serde(rename = "type")]
    record_type: &'static str,
    event_time: i64,
    ingestion_sequence: u64,
    last_activity_at: i64,
    ended_at: i64,
    reason: &'static str,
}

impl SessionRegistry {
    pub(crate) fn new(
        max_sessions: usize,
        ttl: Duration,
        heartbeat_interval: Duration,
        storage: StorageHandle,
    ) -> Result<Self, String> {
        if max_sessions == 0 {
            return Err("ANALYTICS_MAX_SESSIONS must be greater than zero".to_string());
        }
        if ttl.is_zero() {
            return Err("ANALYTICS_SESSION_TTL_SECONDS must be greater than zero".to_string());
        }
        let _ = max_sessions
            .checked_mul(crate::storage::SESSION_BUFFER_CAPACITY)
            .ok_or_else(|| "configured session pool is too large".to_string())?;

        Ok(Self {
            inner: Arc::new(RegistryInner {
                state: Mutex::new(RegistryState {
                    accepting: true,
                    max_sessions,
                    active_slots: 0,
                    sessions: HashMap::with_capacity(max_sessions),
                }),
                storage,
                ttl,
                heartbeat_interval,
                session_closed: Notify::new(),
            }),
        })
    }

    pub(crate) fn create_session(
        &self,
        started_at_millis: i64,
    ) -> Result<CreateSessionOutput, CreateSessionError> {
        let mut state = self.inner.state.lock().unwrap_or_else(|error| error.into_inner());
        if !state.accepting {
            return Err(CreateSessionError::Unavailable);
        }
        if state.active_slots >= state.max_sessions {
            return Err(CreateSessionError::Capacity);
        }

        let session_id = generate_session_id(&state.sessions).ok_or(CreateSessionError::IdGeneration)?;
        let journal = self
            .inner
            .storage
            .create_journal(session_id, started_at_millis)
            .map_err(CreateSessionError::Storage)?;
        let (sender, receiver) = mpsc::channel(SESSION_CHANNEL_CAPACITY);
        state.sessions.insert(session_id, sender);
        state.active_slots = state.active_slots.saturating_add(1);
        drop(state);

        let registry = self.clone();
        let ttl = self.inner.ttl;
        tokio::spawn(async move {
            if let Err(error) = run_session_owner(
                session_id,
                started_at_millis,
                ttl,
                journal,
                registry.clone(),
                receiver,
            )
            .await
            {
                eprintln!("session {session_id} abandoned: {error}");
            }
            registry.release(session_id);
        });

        Ok(CreateSessionOutput {
            session_id,
            expires_at_millis: started_at_millis.saturating_add(duration_millis_i64(ttl)),
            ttl_seconds: ttl.as_secs().min(i64::MAX as u64) as i64,
            heartbeat_interval_seconds: self
                .inner
                .heartbeat_interval
                .as_secs()
                .min(i64::MAX as u64) as i64,
        })
    }

    pub(crate) async fn ingest_page_view(&self, event: PageViewEvent) -> Result<(), RouteError> {
        let sender = self.sender_for(event.session_id)?;
        let (respond_sender, respond_receiver) = oneshot::channel();
        match sender.try_send(SessionCommand::PageView {
            event,
            respond_to: respond_sender,
        }) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => return Err(RouteError::Full),
            Err(TrySendError::Closed(_)) => return Err(RouteError::NotFound),
        }
        respond_receiver
            .await
            .map_err(|_| RouteError::NotFound)?
            .map_err(RouteError::Failed)
    }

    pub(crate) async fn keep_alive(
        &self,
        event: KeepAliveEvent,
    ) -> Result<KeepAliveOutput, RouteError> {
        let sender = self.sender_for(event.session_id)?;
        let (respond_sender, respond_receiver) = oneshot::channel();
        match sender.try_send(SessionCommand::Ping {
            event,
            respond_to: respond_sender,
        }) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => return Err(RouteError::Full),
            Err(TrySendError::Closed(_)) => return Err(RouteError::NotFound),
        }
        respond_receiver
            .await
            .map_err(|_| RouteError::NotFound)?
            .map_err(RouteError::Failed)
    }

    pub(crate) async fn shutdown(&self, timeout: Duration) -> Result<(), String> {
        let shutdown = async {
            let senders = {
                let mut state = self.inner.state.lock().unwrap_or_else(|error| error.into_inner());
                state.accepting = false;
                state.sessions.values().cloned().collect::<Vec<_>>()
            };

            for sender in senders {
                let _ = sender.send(SessionCommand::Shutdown).await;
            }

            loop {
                let notified = self.inner.session_closed.notified();
                let is_empty = self
                    .inner
                    .state
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .active_slots
                    == 0;
                if is_empty {
                    return;
                }
                notified.await;
            }
        };

        tokio::time::timeout(timeout, shutdown)
            .await
            .map_err(|_| "timed out closing active sessions".to_string())
    }

    fn sender_for(&self, session_id: u64) -> Result<mpsc::Sender<SessionCommand>, RouteError> {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .sessions
            .get(&session_id)
            .cloned()
            .ok_or(RouteError::NotFound)
    }

    fn prevent_routing(&self, session_id: u64) {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .sessions
            .remove(&session_id);
    }

    fn release(&self, session_id: u64) {
        let mut state = self.inner.state.lock().unwrap_or_else(|error| error.into_inner());
        state.sessions.remove(&session_id);
        state.active_slots = state.active_slots.saturating_sub(1);
        drop(state);
        self.inner.session_closed.notify_waiters();
    }

    #[cfg(test)]
    pub(crate) fn active_count(&self) -> usize {
        self.inner
            .state
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .active_slots
    }
}

async fn run_session_owner(
    session_id: u64,
    started_at_millis: i64,
    ttl: Duration,
    mut journal: SessionJournal,
    registry: SessionRegistry,
    mut receiver: mpsc::Receiver<SessionCommand>,
) -> Result<(), String> {
    let mut last_activity_at = started_at_millis;
    let mut sequence = 0u64;
    journal.append_record(&SessionStartedRecord {
        schema_version: SCHEMA_VERSION,
        record_type: "session_started",
        event_time: started_at_millis,
        ingestion_sequence: sequence,
        session_id,
        started_at: started_at_millis,
    })?;
    let mut timer = Box::pin(tokio::time::sleep(ttl));
    let close_reason;

    loop {
        tokio::select! {
            command = receiver.recv() => {
                match command {
                    Some(SessionCommand::Shutdown) | None => {
                        close_reason = "shutdown";
                        break;
                    }
                    Some(command) => {
                        match accept_command(
                            command,
                            session_id,
                            ttl,
                            &mut journal,
                            &mut sequence,
                            &mut last_activity_at,
                        ) {
                            Ok(()) => reset_timer(&mut timer, ttl),
                            Err(error) => {
                                registry.prevent_routing(session_id);
                                receiver.close();
                                fail_pending_commands(&mut receiver, &error).await;
                                return Err(error);
                            }
                        }
                    }
                }
            }
            _ = &mut timer => {
                close_reason = "ttl";
                break;
            }
        }
    }

    registry.prevent_routing(session_id);
    receiver.close();
    while let Some(command) = receiver.recv().await {
        if matches!(command, SessionCommand::Shutdown) {
            continue;
        }
        if let Err(error) = accept_command(
            command,
            session_id,
            ttl,
            &mut journal,
            &mut sequence,
            &mut last_activity_at,
        ) {
            fail_pending_commands(&mut receiver, &error).await;
            return Err(error);
        }
    }

    let ended_at = now_utc_millis();
    sequence = sequence.saturating_add(1);
    journal.append_record(&SessionEndedRecord {
        schema_version: SCHEMA_VERSION,
        record_type: "session_ended",
        event_time: ended_at,
        ingestion_sequence: sequence,
        last_activity_at,
        ended_at,
        reason: close_reason,
    })?;
    journal.finish()?;
    Ok(())
}

fn accept_command(
    command: SessionCommand,
    session_id: u64,
    ttl: Duration,
    journal: &mut SessionJournal,
    sequence: &mut u64,
    last_activity_at: &mut i64,
) -> Result<(), String> {
    let accepted_at = now_utc_millis();
    match command {
        SessionCommand::PageView { event, respond_to } => {
            *sequence = sequence.saturating_add(1);
            let result = journal.append_record(&PageViewRecord {
                schema_version: SCHEMA_VERSION,
                record_type: "page_view",
                event_time: event.event_time_millis,
                ingestion_sequence: *sequence,
                path: &event.path,
                referrer: event.referrer.as_deref(),
            });
            if result.is_ok() {
                *last_activity_at = accepted_at;
            }
            let response_result = result.clone();
            let _ = respond_to.send(response_result);
            result
        }
        SessionCommand::Ping { event, respond_to } => {
            let _client_event_time = event.event_time_millis;
            *last_activity_at = accepted_at;
            let output = KeepAliveOutput {
                session_id,
                expires_at_millis: accepted_at.saturating_add(duration_millis_i64(ttl)),
            };
            let _ = respond_to.send(Ok(output));
            Ok(())
        }
        SessionCommand::Shutdown => Ok(()),
    }
}

async fn fail_pending_commands(receiver: &mut mpsc::Receiver<SessionCommand>, error: &str) {
    while let Some(command) = receiver.recv().await {
        match command {
            SessionCommand::PageView { respond_to, .. } => {
                let _ = respond_to.send(Err(error.to_string()));
            }
            SessionCommand::Ping { respond_to, .. } => {
                let _ = respond_to.send(Err(error.to_string()));
            }
            SessionCommand::Shutdown => {}
        }
    }
}

fn reset_timer(timer: &mut std::pin::Pin<Box<Sleep>>, ttl: Duration) {
    timer.as_mut().reset(Instant::now() + ttl);
}

fn generate_session_id(sessions: &HashMap<u64, mpsc::Sender<SessionCommand>>) -> Option<u64> {
    for _ in 0..8 {
        let candidate = random::<u64>() & MAX_SAFE_JAVASCRIPT_INTEGER;
        if candidate != 0 && !sessions.contains_key(&candidate) {
            return Some(candidate);
        }
    }
    None
}

fn duration_millis_i64(duration: Duration) -> i64 {
    duration.as_millis().min(i64::MAX as u128) as i64
}

#[cfg(test)]
mod tests {
    use super::{SessionCommand, SESSION_CHANNEL_CAPACITY};
    use tokio::sync::mpsc::error::TrySendError;

    #[test]
    fn session_channel_accepts_eight_commands_and_rejects_the_ninth() {
        let (sender, _receiver) = tokio::sync::mpsc::channel(SESSION_CHANNEL_CAPACITY);
        for _ in 0..SESSION_CHANNEL_CAPACITY {
            sender
                .try_send(SessionCommand::Shutdown)
                .expect("first eight commands should fit");
        }
        assert!(matches!(
            sender.try_send(SessionCommand::Shutdown),
            Err(TrySendError::Full(_))
        ));
    }
}
