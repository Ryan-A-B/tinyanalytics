use std::collections::{HashMap, VecDeque};

use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;

use crate::id::Id128;
use crate::models::{IngressConfig, IngressError, ValidatedEvent};
use crate::session::{run_worker, WorkerCommand, WorkerEvent, WorkerId};
use crate::storage::StorageHandle;

pub(crate) enum SupervisorRequest {
    CreateSession {
        session_id: Id128,
        client_id: Id128,
        started_at_server_millis: i64,
        event: ValidatedEvent,
        respond_to: oneshot::Sender<Result<(), IngressError>>,
    },
    Event {
        session_id: Id128,
        event: ValidatedEvent,
        respond_to: oneshot::Sender<Result<(), IngressError>>,
    },
    Ping {
        session_id: Id128,
        respond_to: oneshot::Sender<Result<(), IngressError>>,
    },
    Shutdown { respond_to: oneshot::Sender<Result<(), String>> },
}

#[derive(Clone)]
pub(crate) struct SupervisorHandle {
    sender: mpsc::Sender<SupervisorRequest>,
}

pub(crate) struct SupervisorRuntime {
    task: tokio::task::JoinHandle<Result<(), String>>,
    failure: watch::Receiver<Option<String>>,
}

struct WorkerRecord {
    sender: mpsc::Sender<WorkerCommand>,
    state: WorkerState,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum WorkerState {
    Idle,
    Active { session_id: Id128, client_id: Id128 },
    Closing { session_id: Id128 },
}

struct SupervisorState {
    workers: Vec<WorkerRecord>,
    active_sessions: HashMap<Id128, WorkerId>,
    idle_workers: VecDeque<WorkerId>,
    accepting: bool,
}

pub(crate) fn start(
    config: &IngressConfig,
    storage: StorageHandle,
) -> (SupervisorHandle, SupervisorRuntime) {
    let (request_sender, request_receiver) = mpsc::channel(config.supervisor_request_capacity);
    let (event_sender, event_receiver) = mpsc::channel(config.worker_event_capacity);
    let mut workers = Vec::with_capacity(config.worker_count);
    let mut joins = JoinSet::new();
    for worker_id in 0..config.worker_count {
        let (sender, receiver) = mpsc::channel(config.worker_mailbox_capacity);
        let journal = storage.create_journal(config.session_buffer_bytes);
        let worker_events = event_sender.clone();
        let ttl = config.session_ttl;
        joins.spawn(async move {
            (worker_id, run_worker(worker_id, journal, ttl, receiver, worker_events).await)
        });
        workers.push(WorkerRecord { sender, state: WorkerState::Idle });
    }
    drop(event_sender);
    let state = SupervisorState {
        workers,
        active_sessions: HashMap::with_capacity(config.worker_count),
        idle_workers: (0..config.worker_count).collect(),
        accepting: true,
    };
    let (failure_sender, failure) = watch::channel(None);
    let task = tokio::spawn(async move {
        let result = run_supervisor(state, request_receiver, event_receiver, joins).await;
        if let Err(error) = &result { let _ = failure_sender.send(Some(error.clone())); }
        result
    });
    (SupervisorHandle { sender: request_sender }, SupervisorRuntime { task, failure })
}

impl SupervisorHandle {
    pub(crate) async fn create_session(&self, session_id: Id128, client_id: Id128, started: i64, event: ValidatedEvent) -> Result<(), IngressError> {
        self.request(|respond_to| SupervisorRequest::CreateSession { session_id, client_id, started_at_server_millis: started, event, respond_to }).await
    }
    pub(crate) async fn event(&self, session_id: Id128, event: ValidatedEvent) -> Result<(), IngressError> {
        self.request(|respond_to| SupervisorRequest::Event { session_id, event, respond_to }).await
    }
    pub(crate) async fn ping(&self, session_id: Id128) -> Result<(), IngressError> {
        self.request(|respond_to| SupervisorRequest::Ping { session_id, respond_to }).await
    }
    async fn request(&self, make: impl FnOnce(oneshot::Sender<Result<(), IngressError>>) -> SupervisorRequest) -> Result<(), IngressError> {
        let (tx, rx) = oneshot::channel();
        match self.sender.try_send(make(tx)) {
            Ok(()) => rx.await.unwrap_or(Err(IngressError::SupervisorUnavailable)),
            Err(TrySendError::Full(_)) => Err(IngressError::SupervisorFull),
            Err(TrySendError::Closed(_)) => Err(IngressError::SupervisorUnavailable),
        }
    }
}

impl SupervisorRuntime {
    pub(crate) async fn wait_for_failure(&mut self) -> String {
        loop {
            if let Some(error) = self.failure.borrow().clone() { return error; }
            if self.failure.changed().await.is_err() { return "supervisor stopped unexpectedly".to_string(); }
        }
    }

    pub(crate) async fn shutdown(self, handle: &SupervisorHandle) -> Result<(), String> {
        let (tx, rx) = oneshot::channel();
        handle.sender.send(SupervisorRequest::Shutdown { respond_to: tx }).await
            .map_err(|_| "supervisor is unavailable".to_string())?;
        rx.await.map_err(|_| "supervisor stopped during shutdown".to_string())??;
        self.task.await.map_err(|error| format!("supervisor task failed: {error}"))?
    }
}

async fn run_supervisor(
    mut state: SupervisorState,
    mut requests: mpsc::Receiver<SupervisorRequest>,
    mut events: mpsc::Receiver<WorkerEvent>,
    mut joins: JoinSet<(WorkerId, Result<(), String>)>,
) -> Result<(), String> {
    loop {
        tokio::select! {
            biased;
            event = events.recv() => handle_worker_event(&mut state, event.ok_or_else(|| "worker lifecycle channel closed".to_string())?).await?,
            request = requests.recv() => {
                match request.ok_or_else(|| "supervisor request channel closed".to_string())? {
                    SupervisorRequest::Shutdown { respond_to } => {
                        state.accepting = false;
                        for worker_id in 0..state.workers.len() {
                            let sender = state.workers[worker_id].sender.clone();
                            loop {
                                tokio::select! {
                                    biased;
                                    Some(event) = events.recv() => handle_worker_event(&mut state, event).await?,
                                    result = sender.send(WorkerCommand::Shutdown) => {
                                        result.map_err(|_| "worker mailbox closed during shutdown".to_string())?;
                                        break;
                                    }
                                }
                            }
                        }
                        while !joins.is_empty() {
                            tokio::select! {
                                biased;
                                Some(event) = events.recv() => handle_worker_event(&mut state, event).await?,
                                joined = joins.join_next() => {
                                    let (_, result) = joined.ok_or_else(|| "worker join set became empty".to_string())?
                                        .map_err(|error| format!("worker panicked: {error}"))?;
                                    result?;
                                }
                            }
                        }
                        let _ = respond_to.send(Ok(()));
                        return Ok(());
                    }
                    request => handle_request(&mut state, request)?,
                }
            }
            joined = joins.join_next(), if !joins.is_empty() => {
                let (worker_id, result) = joined.ok_or_else(|| "worker join set became empty".to_string())?
                    .map_err(|error| format!("worker panicked: {error}"))?;
                return Err(format!("worker {worker_id} exited unexpectedly: {}", result.err().unwrap_or_else(|| "clean return".to_string())));
            }
        }
    }
}

fn handle_request(state: &mut SupervisorState, request: SupervisorRequest) -> Result<(), String> {
    match request {
        SupervisorRequest::CreateSession { session_id, client_id, started_at_server_millis, event, respond_to } => {
            let result = create_session(state, session_id, client_id, started_at_server_millis, event);
            let _ = respond_to.send(result);
        }
        SupervisorRequest::Event { session_id, event, respond_to } => {
            let result = route(state, session_id, WorkerCommand::Event(event));
            let _ = respond_to.send(result);
        }
        SupervisorRequest::Ping { session_id, respond_to } => {
            let result = route(state, session_id, WorkerCommand::Ping);
            let _ = respond_to.send(result);
        }
        SupervisorRequest::Shutdown { .. } => unreachable!(),
    }
    Ok(())
}

fn create_session(state: &mut SupervisorState, session_id: Id128, client_id: Id128, started: i64, event: ValidatedEvent) -> Result<(), IngressError> {
    if !state.accepting { return Err(IngressError::SupervisorUnavailable); }
    if let Some(&worker_id) = state.active_sessions.get(&session_id) {
        return match state.workers[worker_id].state {
            WorkerState::Active { session_id: active, client_id: owner } if active == session_id && owner == client_id => Ok(()),
            WorkerState::Active { .. } => Err(IngressError::DuplicateSession),
            _ => Err(IngressError::WorkerFailed),
        };
    }
    let worker_id = state.idle_workers.pop_front().ok_or(IngressError::NoAvailableWorker)?;
    if state.workers[worker_id].state != WorkerState::Idle { return Err(IngressError::WorkerFailed); }
    let command = WorkerCommand::Activate { session_id, client_id, started_at_server_millis: started, session_created: event };
    match state.workers[worker_id].sender.try_send(command) {
        Ok(()) => {}
        Err(TrySendError::Full(_)) => { state.idle_workers.push_front(worker_id); return Err(IngressError::WorkerMailboxFull); }
        Err(TrySendError::Closed(_)) => { state.idle_workers.push_front(worker_id); return Err(IngressError::WorkerFailed); }
    }
    state.workers[worker_id].state = WorkerState::Active { session_id, client_id };
    state.active_sessions.insert(session_id, worker_id);
    Ok(())
}

fn route(state: &mut SupervisorState, session_id: Id128, command: WorkerCommand) -> Result<(), IngressError> {
    let worker_id = *state.active_sessions.get(&session_id).ok_or(IngressError::SessionNotFound)?;
    if !matches!(state.workers[worker_id].state, WorkerState::Active { session_id: active, .. } if active == session_id) {
        return Err(IngressError::WorkerFailed);
    }
    match state.workers[worker_id].sender.try_send(command) {
        Ok(()) => Ok(()),
        Err(TrySendError::Full(_)) => Err(IngressError::WorkerMailboxFull),
        Err(TrySendError::Closed(_)) => Err(IngressError::WorkerFailed),
    }
}

async fn handle_worker_event(state: &mut SupervisorState, event: WorkerEvent) -> Result<(), String> {
    match event {
        WorkerEvent::RequestClose { worker_id, session_id } => {
            let worker = state.workers.get_mut(worker_id).ok_or_else(|| "invalid worker id".to_string())?;
            if !matches!(worker.state, WorkerState::Active { session_id: active, .. } if active == session_id) {
                return Err("invalid active-to-closing transition".to_string());
            }
            if state.active_sessions.remove(&session_id) != Some(worker_id) {
                return Err("active session mapping mismatch".to_string());
            }
            worker.state = WorkerState::Closing { session_id };
            worker.sender.send(WorkerCommand::CloseGranted).await
                .map_err(|_| "worker mailbox closed before close grant".to_string())?;
        }
        WorkerEvent::Available { worker_id } => {
            let worker = state.workers.get_mut(worker_id).ok_or_else(|| "invalid worker id".to_string())?;
            if !matches!(worker.state, WorkerState::Closing { .. }) {
                return Err("invalid closing-to-idle transition".to_string());
            }
            worker.state = WorkerState::Idle;
            state.idle_workers.push_back(worker_id);
        }
    }
    Ok(())
}

pub(crate) fn run_routing_benchmark(iterations: usize) -> Result<(), String> {
    use std::time::Instant;
    let mut workers = Vec::with_capacity(32);
    let mut receivers = Vec::with_capacity(32);
    let mut active_sessions = HashMap::with_capacity(32);
    for index in 0..32usize {
        let (sender, receiver) = mpsc::channel(8);
        let session_id = benchmark_id(index + 1);
        workers.push(WorkerRecord { sender, state: WorkerState::Active { session_id, client_id: benchmark_id(100 + index) } });
        receivers.push(receiver);
        active_sessions.insert(session_id, index);
    }
    let mut state = SupervisorState { workers, active_sessions, idle_workers: VecDeque::new(), accepting: true };
    let target = benchmark_id(17);
    let event = ValidatedEvent { kind: crate::models::EventKind::PageView, encoded: axum::body::Bytes::from_static(b"representative") };
    let started = Instant::now();
    for _ in 0..iterations {
        let (respond_to, mut response) = oneshot::channel();
        handle_request(&mut state, SupervisorRequest::Event { session_id: target, event: event.clone(), respond_to })?;
        response.try_recv().map_err(|error| format!("routing benchmark response failed: {error}"))?
            .map_err(|error| format!("routing benchmark failed: {error:?}"))?;
        receivers[16].try_recv().map_err(|error| format!("routing benchmark drain failed: {error}"))?;
    }
    crate::benchmarks::report("supervisor route", iterations, started.elapsed().as_nanos());
    let unknown = benchmark_id(250);
    let started = Instant::now();
    for _ in 0..iterations {
        let (respond_to, mut response) = oneshot::channel();
        handle_request(&mut state, SupervisorRequest::Ping { session_id: unknown, respond_to })?;
        if response.try_recv().map_err(|error| format!("unknown benchmark response failed: {error}"))? != Err(IngressError::SessionNotFound) {
            return Err("unknown-session benchmark returned unexpected result".to_string());
        }
    }
    crate::benchmarks::report("supervisor unknown", iterations, started.elapsed().as_nanos());
    Ok(())
}

fn benchmark_id(value: usize) -> Id128 {
    let mut bytes = [0u8; 16];
    bytes[8..].copy_from_slice(&(value as u64).to_be_bytes());
    Id128::from_bytes(bytes).expect("benchmark id is nonzero")
}
