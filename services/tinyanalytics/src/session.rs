use std::time::Duration;

use tokio::sync::mpsc;
use tokio::time::{Instant, Sleep};

use crate::id::Id128;
use crate::models::{EventKind, ValidatedEvent};
use crate::parser::{encode_session_ended, SessionEndReason};
use crate::storage::{now_utc_millis, SessionJournal};

pub(crate) type WorkerId = usize;

#[derive(Debug)]
pub(crate) enum WorkerCommand {
    Activate {
        session_id: Id128,
        client_id: Id128,
        started_at_server_millis: i64,
        session_created: ValidatedEvent,
    },
    Event(ValidatedEvent),
    Ping,
    CloseGranted,
    Shutdown,
}

#[derive(Debug)]
pub(crate) enum WorkerEvent {
    RequestClose { worker_id: WorkerId, session_id: Id128 },
    Available { worker_id: WorkerId },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum CloseMode {
    Client,
    Timeout,
    Shutdown,
}

pub(crate) async fn run_worker(
    worker_id: WorkerId,
    mut journal: SessionJournal,
    ttl: Duration,
    mut commands: mpsc::Receiver<WorkerCommand>,
    events: mpsc::Sender<WorkerEvent>,
) -> Result<(), String> {
    loop {
        let Some(command) = commands.recv().await else { return Err("worker mailbox closed".to_string()) };
        match command {
            WorkerCommand::Activate { session_id, client_id, started_at_server_millis, session_created } => {
                journal.reset(session_id, started_at_server_millis)?;
                if let Err(error) = journal.append_event(&session_created.encoded) {
                    if close_failed(worker_id, session_id, &mut commands, &events, &mut journal, &error).await? { return Ok(()); }
                    continue;
                }
                if run_active(worker_id, session_id, client_id, ttl, &mut commands, &events, &mut journal).await? {
                    return Ok(());
                }
            }
            WorkerCommand::Shutdown => return Ok(()),
            _ => return Err("idle worker received invalid command".to_string()),
        }
    }
}

async fn run_active(
    worker_id: WorkerId,
    session_id: Id128,
    _client_id: Id128,
    ttl: Duration,
    commands: &mut mpsc::Receiver<WorkerCommand>,
    events: &mpsc::Sender<WorkerEvent>,
    journal: &mut SessionJournal,
) -> Result<bool, String> {
    let mut timer = Box::pin(tokio::time::sleep(ttl));
    loop {
        tokio::select! {
            command = commands.recv() => {
                match command.ok_or_else(|| "worker mailbox closed".to_string())? {
                    WorkerCommand::Event(event) if event.kind == EventKind::PageView => {
                        if let Err(error) = journal.append_event(&event.encoded) {
                            return close_failed(worker_id, session_id, commands, events, journal, &error).await;
                        }
                        reset_timer(&mut timer, ttl);
                    }
                    WorkerCommand::Event(event) if event.kind == EventKind::SessionEnded => {
                        return close_session(worker_id, session_id, CloseMode::Client, Some(event), commands, events, journal).await;
                    }
                    WorkerCommand::Ping => reset_timer(&mut timer, ttl),
                    WorkerCommand::Shutdown => {
                        return close_session(worker_id, session_id, CloseMode::Shutdown, None, commands, events, journal).await;
                    }
                    _ => return Err("active worker received invalid command".to_string()),
                }
            }
            _ = &mut timer => {
                return close_session(worker_id, session_id, CloseMode::Timeout, None, commands, events, journal).await;
            }
        }
    }
}

async fn close_session(
    worker_id: WorkerId,
    session_id: Id128,
    mode: CloseMode,
    client_terminal: Option<ValidatedEvent>,
    commands: &mut mpsc::Receiver<WorkerCommand>,
    events: &mpsc::Sender<WorkerEvent>,
    journal: &mut SessionJournal,
) -> Result<bool, String> {
    events.send(WorkerEvent::RequestClose { worker_id, session_id }).await
        .map_err(|_| "worker lifecycle channel closed".to_string())?;
    let mut stop_after_close = mode == CloseMode::Shutdown;
    let mut failed = false;
    loop {
        match commands.recv().await.ok_or_else(|| "worker mailbox closed before close grant".to_string())? {
            WorkerCommand::CloseGranted => break,
            WorkerCommand::Shutdown => stop_after_close = true,
            WorkerCommand::Event(event) if !failed && mode != CloseMode::Client && event.kind == EventKind::PageView => {
                if let Err(error) = journal.append_event(&event.encoded) {
                    eprintln!("worker {worker_id} session {session_id} failed while closing: {error}");
                    journal.abandon();
                    failed = true;
                }
            }
            _ => {}
        }
    }

    if failed {
        if stop_after_close { return Ok(true); }
        events.send(WorkerEvent::Available { worker_id }).await
            .map_err(|_| "worker lifecycle channel closed".to_string())?;
        return Ok(false);
    }
    let terminal = match mode {
        CloseMode::Client => client_terminal.expect("client closure has terminal event").encoded.to_vec(),
        CloseMode::Timeout => encode_session_ended(now_utc_millis(), SessionEndReason::Timeout),
        CloseMode::Shutdown => encode_session_ended(now_utc_millis(), SessionEndReason::Shutdown),
    };
    let result = journal.append_event(&terminal).and_then(|_| journal.finish());
    if let Err(error) = result {
        eprintln!("worker {worker_id} session {session_id} publication failed: {error}");
        journal.abandon();
    }
    if stop_after_close {
        Ok(true)
    } else {
        events.send(WorkerEvent::Available { worker_id }).await
            .map_err(|_| "worker lifecycle channel closed".to_string())?;
        Ok(false)
    }
}

async fn close_failed(
    worker_id: WorkerId,
    session_id: Id128,
    commands: &mut mpsc::Receiver<WorkerCommand>,
    events: &mpsc::Sender<WorkerEvent>,
    journal: &mut SessionJournal,
    error: &str,
) -> Result<bool, String> {
    eprintln!("worker {worker_id} session {session_id} failed: {error}");
    events.send(WorkerEvent::RequestClose { worker_id, session_id }).await
        .map_err(|_| "worker lifecycle channel closed".to_string())?;
    let mut stopping = false;
    loop {
        match commands.recv().await.ok_or_else(|| "worker mailbox closed before close grant".to_string())? {
            WorkerCommand::CloseGranted => break,
            WorkerCommand::Shutdown => stopping = true,
            _ => {}
        }
    }
    journal.abandon();
    if !stopping {
        events.send(WorkerEvent::Available { worker_id }).await
            .map_err(|_| "worker lifecycle channel closed".to_string())?;
    }
    Ok(stopping)
}

fn reset_timer(timer: &mut std::pin::Pin<Box<Sleep>>, ttl: Duration) {
    timer.as_mut().reset(Instant::now() + ttl);
}
