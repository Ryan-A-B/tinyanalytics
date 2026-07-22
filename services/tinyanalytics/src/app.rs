use std::env;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::Notify;

use crate::auth::AuthConfig;
use crate::httpapi::build_router;
use crate::models::{AppState, IngressConfig};
use crate::storage::StorageRuntime;
use crate::supervisor;

pub async fn run_from_env() -> Result<(), String> {
    let host = env::var("ANALYTICS_HOST").unwrap_or_else(|_| "0.0.0.0".to_string());
    let port = env::var("ANALYTICS_PORT").unwrap_or_else(|_| "9000".to_string());
    let data_dir = PathBuf::from(env::var("ANALYTICS_DATA_DIR").unwrap_or_else(|_| "./data".to_string()));
    let auth_config = load_auth_config_from_env()?;
    let config = IngressConfig {
        data_dir,
        worker_count: 32,
        session_buffer_bytes: 256 * 1024,
        worker_mailbox_capacity: 8,
        supervisor_request_capacity: 32,
        worker_event_capacity: 32,
        max_event_body_bytes: 1024,
        session_ttl: Duration::from_secs(60),
        max_clock_skew: Duration::from_secs(120),
        shutdown_timeout: Duration::from_secs(10),
    };

    // Opening owns the process-lifetime lock and clears temp before any worker exists.
    let mut storage = StorageRuntime::open(config.data_dir.clone())?;
    config.validate()?;
    let (supervisor, mut runtime) = supervisor::start(&config, storage.handle());
    let router = build_router(AppState {
        supervisor: supervisor.clone(), auth_config,
        max_event_body_bytes: config.max_event_body_bytes,
        max_clock_skew: config.max_clock_skew,
    });

    let socket_addr = format!("{host}:{port}").parse::<SocketAddr>()
        .map_err(|_| "invalid ANALYTICS_HOST/ANALYTICS_PORT".to_string())?;
    let listener = tokio::net::TcpListener::bind(socket_addr).await
        .map_err(|error| format!("failed to bind socket: {error}"))?;
    let stop_http = Arc::new(Notify::new());
    let stop_for_server = stop_http.clone();
    let server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async move { stop_for_server.notified().await })
            .await.map_err(|error| format!("server error: {error}"))
    });

    let fatal_error = tokio::select! {
        _ = shutdown_signal() => None,
        error = runtime.wait_for_failure() => Some(error),
    };
    stop_http.notify_one();
    if let Some(error) = fatal_error {
        let drain = async {
            server.await.map_err(|join_error| format!("server task failed: {join_error}"))??;
            storage.shutdown().await
        };
        tokio::time::timeout(config.shutdown_timeout, drain).await
            .map_err(|_| "timed out draining HTTP after worker failure".to_string())??;
        return Err(error);
    }
    let shutdown = async {
        server.await.map_err(|error| format!("server task failed: {error}"))??;
        runtime.shutdown(&supervisor).await?;
        storage.shutdown().await
    };
    tokio::time::timeout(config.shutdown_timeout, shutdown).await
        .map_err(|_| "timed out during graceful shutdown".to_string())?
}

pub(crate) fn load_auth_config_from_env() -> Result<AuthConfig, String> {
    let jwt_secret = env::var("ANALYTICS_JWT_SECRET")
        .map_err(|_| "ANALYTICS_JWT_SECRET must be set".to_string())?;
    if jwt_secret.is_empty() { return Err("ANALYTICS_JWT_SECRET must not be empty".to_string()); }
    Ok(AuthConfig { jwt_secret })
}

#[cfg(not(unix))]
async fn shutdown_signal() { let _ = tokio::signal::ctrl_c().await; }

#[cfg(unix)]
async fn shutdown_signal() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut terminate = match signal(SignalKind::terminate()) {
        Ok(signal) => signal,
        Err(error) => { eprintln!("failed to register SIGTERM handler: {error}"); let _ = tokio::signal::ctrl_c().await; return; }
    };
    tokio::select! { _ = tokio::signal::ctrl_c() => {}, _ = terminate.recv() => {} }
}
