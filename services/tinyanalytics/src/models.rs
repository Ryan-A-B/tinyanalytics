use std::path::PathBuf;
use std::time::Duration;

use axum::body::Bytes;
use serde::Deserialize;

use crate::auth::AuthConfig;
use crate::supervisor::SupervisorHandle;

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) supervisor: SupervisorHandle,
    pub(crate) auth_config: AuthConfig,
    pub(crate) max_event_body_bytes: usize,
    pub(crate) max_clock_skew: Duration,
}

#[derive(Clone, Debug)]
pub(crate) struct IngressConfig {
    pub(crate) data_dir: PathBuf,
    pub(crate) worker_count: usize,
    pub(crate) session_buffer_bytes: usize,
    pub(crate) worker_mailbox_capacity: usize,
    pub(crate) supervisor_request_capacity: usize,
    pub(crate) worker_event_capacity: usize,
    pub(crate) max_event_body_bytes: usize,
    pub(crate) session_ttl: Duration,
    pub(crate) max_clock_skew: Duration,
    pub(crate) shutdown_timeout: Duration,
}

impl IngressConfig {
    pub(crate) fn validate(&self) -> Result<(), String> {
        for (name, value) in [
            ("worker_count", self.worker_count),
            ("session_buffer_bytes", self.session_buffer_bytes),
            ("worker_mailbox_capacity", self.worker_mailbox_capacity),
            ("supervisor_request_capacity", self.supervisor_request_capacity),
            ("worker_event_capacity", self.worker_event_capacity),
            ("max_event_body_bytes", self.max_event_body_bytes),
        ] {
            if value == 0 {
                return Err(format!("{name} must be greater than zero"));
            }
        }
        for (name, value) in [
            ("session_ttl", self.session_ttl),
            ("max_clock_skew", self.max_clock_skew),
            ("shutdown_timeout", self.shutdown_timeout),
        ] {
            if value.is_zero() {
                return Err(format!("{name} must be greater than zero"));
            }
        }
        self.worker_count
            .checked_mul(self.session_buffer_bytes)
            .ok_or_else(|| "configured worker buffers exceed addressable memory".to_string())?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum EventKind {
    SessionCreated,
    SessionEnded,
    PageView,
}

#[derive(Clone, Debug)]
pub(crate) struct ValidatedEvent {
    pub(crate) kind: EventKind,
    pub(crate) encoded: Bytes,
}

#[allow(dead_code)]
#[derive(Clone, Debug, Eq, PartialEq)]
pub(crate) enum IngressError {
    NoAvailableWorker,
    SupervisorFull,
    SupervisorUnavailable,
    SessionNotFound,
    DuplicateSession,
    WorkerMailboxFull,
    WorkerFailed,
    StorageFailure,
}

#[derive(Deserialize)]
pub(crate) struct AccessTokenQuery {
    pub(crate) access_token: Option<String>,
}
