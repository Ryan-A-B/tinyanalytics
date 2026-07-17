use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;

use crate::auth::AuthConfig;
use crate::httpapi::build_router;
use crate::models::{AppState, IngressConfig};
use crate::session::SessionRegistry;
use crate::storage::StorageRuntime;

const DEFAULT_MAX_SESSIONS: usize = 32;
const DEFAULT_SESSION_TTL_SECONDS: u64 = 60;
const HEARTBEAT_INTERVAL_SECONDS: u64 = 20;
const SHUTDOWN_TIMEOUT_SECONDS: u64 = 10;

pub async fn run_from_env() -> Result<(), String> {
    let host = env::var("ANALYTICS_HOST").unwrap_or_else(|_| "0.0.0.0".to_string());
    let port = env::var("ANALYTICS_PORT").unwrap_or_else(|_| "9000".to_string());
    let data_dir = PathBuf::from(
        env::var("ANALYTICS_DATA_DIR").unwrap_or_else(|_| "./data".to_string()),
    );
    let max_sessions = parse_env_or_default("ANALYTICS_MAX_SESSIONS", DEFAULT_MAX_SESSIONS)?;
    let session_ttl_seconds = parse_env_or_default(
        "ANALYTICS_SESSION_TTL_SECONDS",
        DEFAULT_SESSION_TTL_SECONDS,
    )?;
    if session_ttl_seconds < HEARTBEAT_INTERVAL_SECONDS.saturating_mul(3) {
        return Err(format!(
            "ANALYTICS_SESSION_TTL_SECONDS must be at least {} for the 20-second heartbeat",
            HEARTBEAT_INTERVAL_SECONDS * 3
        ));
    }
    let auth_config = load_auth_config_from_env()?;
    let config = IngressConfig {
        data_dir,
        max_sessions,
        session_ttl: Duration::from_secs(session_ttl_seconds),
        heartbeat_interval: Duration::from_secs(HEARTBEAT_INTERVAL_SECONDS),
    };

    let mut storage = StorageRuntime::open(config.data_dir.clone())?;
    let sessions = SessionRegistry::new(
        config.max_sessions,
        config.session_ttl,
        config.heartbeat_interval,
        storage.handle(),
    )?;
    let router = build_router(AppState {
        sessions: sessions.clone(),
        auth_config,
    });

    let socket_addr = format!("{host}:{port}")
        .parse::<SocketAddr>()
        .map_err(|_| "invalid ANALYTICS_HOST/ANALYTICS_PORT".to_string())?;
    let listener = tokio::net::TcpListener::bind(socket_addr)
        .await
        .map_err(|error| format!("failed to bind socket: {error}"))?;

    let serve_result = axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .map_err(|error| format!("server error: {error}"));

    let session_shutdown_result = sessions
        .shutdown(Duration::from_secs(SHUTDOWN_TIMEOUT_SECONDS))
        .await;
    let storage_shutdown_result = storage.shutdown().await;

    serve_result?;
    session_shutdown_result?;
    storage_shutdown_result
}

pub(crate) fn load_auth_config_from_env() -> Result<AuthConfig, String> {
    let jwt_secret = env::var("ANALYTICS_JWT_SECRET")
        .map_err(|_| "ANALYTICS_JWT_SECRET must be set".to_string())?;
    if jwt_secret.is_empty() {
        return Err("ANALYTICS_JWT_SECRET must not be empty".to_string());
    }
    Ok(AuthConfig { jwt_secret })
}

fn parse_env_or_default<T>(name: &str, default: T) -> Result<T, String>
where
    T: std::str::FromStr,
{
    match env::var(name) {
        Ok(value) => value
            .parse::<T>()
            .map_err(|_| format!("{name} has an invalid value")),
        Err(_) => Ok(default),
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(unix)]
async fn shutdown_signal() {
    use tokio::signal::unix::{signal, SignalKind};

    let mut terminate = match signal(SignalKind::terminate()) {
        Ok(signal) => signal,
        Err(error) => {
            eprintln!("failed to register SIGTERM handler: {error}");
            let _ = tokio::signal::ctrl_c().await;
            return;
        }
    };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = terminate.recv() => {}
    }
}
