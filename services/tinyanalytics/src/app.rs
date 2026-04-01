use std::env;
use std::net::SocketAddr;

use tokio::sync::{mpsc, oneshot};

use crate::auth::AuthConfig;
use crate::httpapi::build_router;
use crate::models::{AppState, RunWorkerConfig};
use crate::worker::run_worker;

pub async fn run_from_env() -> Result<(), String> {
    let db_path = env::var("ANALYTICS_DB_PATH").unwrap_or_else(|_| "./analytics_v0.db".to_string());
    let host = env::var("ANALYTICS_HOST").unwrap_or_else(|_| "0.0.0.0".to_string());
    let port = env::var("ANALYTICS_PORT").unwrap_or_else(|_| "9000".to_string());
    let queue_capacity = env::var("ANALYTICS_QUEUE_CAPACITY")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(4096);
    let max_sessions = env::var("ANALYTICS_MAX_SESSIONS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .unwrap_or(50);
    let session_ttl_seconds = env::var("ANALYTICS_SESSION_TTL_SECONDS")
        .ok()
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(12);
    let auth_config = load_auth_config_from_env()?;

    let (worker_sender, worker_receiver) = mpsc::channel(queue_capacity);
    let (worker_ready_sender, worker_ready_receiver) = oneshot::channel();
    tokio::spawn(run_worker(
        worker_receiver,
        db_path,
        RunWorkerConfig {
            max_sessions,
            session_ttl_seconds,
        },
        Some(worker_ready_sender),
    ));

    match worker_ready_receiver.await {
        Ok(Ok(())) => {}
        Ok(Err(error)) => return Err(error),
        Err(_) => return Err("worker startup task ended before reporting readiness".to_string()),
    }

    let state = AppState {
        worker_sender,
        auth_config,
    };
    let router = build_router(state);

    let socket_addr = format!("{host}:{port}")
        .parse::<SocketAddr>()
        .map_err(|_| "invalid ANALYTICS_HOST/ANALYTICS_PORT".to_string())?;

    let listener = tokio::net::TcpListener::bind(socket_addr)
        .await
        .map_err(|error| format!("failed to bind socket: {error}"))?;

    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .map_err(|error| format!("server error: {error}"))
}

pub(crate) fn load_auth_config_from_env() -> Result<AuthConfig, String> {
    let jwt_secret = env::var("ANALYTICS_JWT_SECRET")
        .map_err(|_| "ANALYTICS_JWT_SECRET must be set".to_string())?;

    if jwt_secret.is_empty() {
        return Err("ANALYTICS_JWT_SECRET must not be empty".to_string());
    }

    Ok(AuthConfig { jwt_secret })
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    ctrl_c.await;
}
