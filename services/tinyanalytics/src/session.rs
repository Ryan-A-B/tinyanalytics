use std::collections::HashMap;

use rand::random;

use crate::models::{
    CreateSessionOutput, CurrentBucketState, HashLenKey, KeepAliveEvent, KeepAliveOutput, SessionSlot,
    SessionStore, TouchSessionOutput,
};

pub(crate) fn new_session_store(max_sessions: usize, ttl_millis: i64) -> SessionStore {
    let mut slots = Vec::with_capacity(max_sessions);
    let mut free_slot_indices = Vec::with_capacity(max_sessions);
    for slot_index in 0..max_sessions {
        slots.push(SessionSlot {
            in_use: false,
            session_id: 0,
            started_at_millis: 0,
            last_seen_millis: 0,
            expires_at_millis: 0,
            page_view_count: 0,
            visit_counted: false,
            entry_page_key: None,
            entry_referrer_key: None,
        });
        free_slot_indices.push(slot_index);
    }

    SessionStore {
        ttl_millis,
        slots,
        free_slot_indices,
        session_to_slot_index: HashMap::with_capacity(max_sessions),
    }
}

pub(crate) fn create_session(
    _current_bucket_state: &mut CurrentBucketState,
    session_store: &mut SessionStore,
    event_time_millis: i64,
) -> Result<CreateSessionOutput, String> {
    let free_slot_index = match session_store.free_slot_indices.pop() {
        Some(value) => value,
        None => return Err("session capacity reached".to_string()),
    };

    let mut session_id = 0u64;
    for _ in 0..8 {
        let candidate = random::<u64>() & ((1u64 << 53) - 1);
        if candidate != 0 && !session_store.session_to_slot_index.contains_key(&candidate) {
            session_id = candidate;
            break;
        }
    }
    if session_id == 0 {
        session_store.free_slot_indices.push(free_slot_index);
        return Err("failed generating session id".to_string());
    }

    let expires_at_millis = event_time_millis.saturating_add(session_store.ttl_millis);
    let slot = &mut session_store.slots[free_slot_index];
    slot.in_use = true;
    slot.session_id = session_id;
    slot.started_at_millis = event_time_millis;
    slot.last_seen_millis = event_time_millis;
    slot.expires_at_millis = expires_at_millis;
    slot.page_view_count = 0;

    session_store
        .session_to_slot_index
        .insert(session_id, free_slot_index);

    Ok(CreateSessionOutput {
        session_id,
        expires_at_millis,
        ttl_seconds: session_store.ttl_millis / 1000,
        heartbeat_interval_seconds: 5,
    })
}

pub(crate) fn keepalive_session(
    session_store: &mut SessionStore,
    event: KeepAliveEvent,
) -> Result<KeepAliveOutput, String> {
    let _ = touch_session(
        session_store,
        event.session_id,
        event.event_time_millis,
        false,
        None,
        None,
    )?;

    let slot_index = match session_store.session_to_slot_index.get(&event.session_id) {
        Some(value) => *value,
        None => return Err("session not found".to_string()),
    };
    let slot = &session_store.slots[slot_index];

    Ok(KeepAliveOutput {
        session_id: slot.session_id,
        expires_at_millis: slot.expires_at_millis,
    })
}

pub(crate) fn touch_session(
    session_store: &mut SessionStore,
    session_id: u64,
    event_time_millis: i64,
    increment_page_view: bool,
    entry_page_key: Option<HashLenKey>,
    entry_referrer_key: Option<HashLenKey>,
) -> Result<TouchSessionOutput, String> {
    let slot_index = match session_store.session_to_slot_index.get(&session_id) {
        Some(value) => *value,
        None => return Err("session not found".to_string()),
    };

    let slot = &mut session_store.slots[slot_index];
    if event_time_millis > slot.expires_at_millis {
        return Err("session expired".to_string());
    }

    if event_time_millis > slot.last_seen_millis {
        slot.last_seen_millis = event_time_millis;
    }
    slot.expires_at_millis = slot.last_seen_millis.saturating_add(session_store.ttl_millis);
    let mut output = TouchSessionOutput {
        new_visit_counted: false,
        entry_page_key: None,
        entry_referrer_key: None,
    };

    if increment_page_view {
        if !slot.visit_counted {
            slot.visit_counted = true;
            slot.entry_page_key = entry_page_key;
            slot.entry_referrer_key = entry_referrer_key;
            output.new_visit_counted = true;
            output.entry_page_key = entry_page_key;
            output.entry_referrer_key = entry_referrer_key;
        }
        slot.page_view_count = slot.page_view_count.saturating_add(1);
    }

    Ok(output)
}

pub(crate) fn expire_sessions(
    current_bucket_state: &mut CurrentBucketState,
    session_store: &mut SessionStore,
    now_millis: i64,
) -> Result<(), String> {
    let mut expired_session_ids = Vec::new();
    for (session_id, slot_index) in &session_store.session_to_slot_index {
        let slot = &session_store.slots[*slot_index];
        if slot.in_use && slot.expires_at_millis <= now_millis {
            expired_session_ids.push(*session_id);
        }
    }

    for session_id in expired_session_ids {
        finalize_session(current_bucket_state, session_store, session_id)?;
    }

    Ok(())
}

pub(crate) fn finalize_session(
    current_bucket_state: &mut CurrentBucketState,
    session_store: &mut SessionStore,
    session_id: u64,
) -> Result<(), String> {
    let slot_index = match session_store.session_to_slot_index.remove(&session_id) {
        Some(value) => value,
        None => return Ok(()),
    };

    let slot = &mut session_store.slots[slot_index];
    if !slot.in_use {
        session_store.free_slot_indices.push(slot_index);
        return Ok(());
    }

    let session_duration_seconds = ((slot.last_seen_millis.saturating_sub(slot.started_at_millis)) / 1000)
        .max(0)
        .min(u16::MAX as i64) as u64;
    let is_bounce = slot.page_view_count <= 1;
    if slot.visit_counted {
        current_bucket_state.completed_visits = current_bucket_state.completed_visits.saturating_add(1);
        current_bucket_state.total_visit_duration_seconds = current_bucket_state
            .total_visit_duration_seconds
            .saturating_add(session_duration_seconds);
        if is_bounce {
            current_bucket_state.bounce_visits = current_bucket_state.bounce_visits.saturating_add(1);
        }
    }

    slot.in_use = false;
    slot.session_id = 0;
    slot.started_at_millis = 0;
    slot.last_seen_millis = 0;
    slot.expires_at_millis = 0;
    slot.page_view_count = 0;
    slot.visit_counted = false;
    slot.entry_page_key = None;
    slot.entry_referrer_key = None;
    session_store.free_slot_indices.push(slot_index);

    Ok(())
}
