use std::path::PathBuf;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::auth::AuthConfig;
use crate::session::SessionRegistry;

#[derive(Clone)]
pub(crate) struct AppState {
    pub(crate) sessions: SessionRegistry,
    pub(crate) auth_config: AuthConfig,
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

#[derive(Clone, Copy, Debug)]
pub(crate) struct CreateSessionOutput {
    pub(crate) session_id: u64,
    pub(crate) expires_at_millis: i64,
    pub(crate) ttl_seconds: i64,
    pub(crate) heartbeat_interval_seconds: i64,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct KeepAliveOutput {
    pub(crate) session_id: u64,
    pub(crate) expires_at_millis: i64,
}

#[derive(Clone, Debug)]
pub(crate) struct IngressConfig {
    pub(crate) data_dir: PathBuf,
    pub(crate) max_sessions: usize,
    pub(crate) session_ttl: Duration,
    pub(crate) heartbeat_interval: Duration,
}

#[derive(Deserialize)]
pub(crate) struct AccessTokenQuery {
    pub(crate) access_token: Option<String>,
}
