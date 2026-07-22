use crate::id::{Id128, ID_BYTES};
use crate::models::{EventKind, ValidatedEvent};
use axum::body::Bytes;
use std::time::Duration;

pub(crate) const EVENT_TYPE_SESSION_CREATED: i32 = 1;
pub(crate) const EVENT_TYPE_SESSION_ENDED: i32 = 2;
pub(crate) const EVENT_TYPE_PAGE_VIEW: i32 = 3;

const MAX_PATH_BYTES: usize = 2048;
const MAX_REFERRER_BYTES: usize = 4096;
const MAX_USER_AGENT_BYTES: usize = 256;
const MAX_LANGUAGE_BYTES: usize = 64;
const MAX_TIMEZONE_BYTES: usize = 64;
const MAX_DEVICE_DIMENSION: i32 = 65535;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum SessionEndReason {
    Timeout = 1,
    VisibilityChange = 2,
    PageHide = 3,
    Shutdown = 4,
}

impl SessionEndReason {
    pub(crate) fn code(self) -> i32 {
        self as i32
    }

    pub(crate) fn from_client_code(code: i32) -> Result<Self, String> {
        match code {
            2 => Ok(Self::VisibilityChange),
            3 => Ok(Self::PageHide),
            _ => Err("unsupported client session end reason".to_string()),
        }
    }
}

#[cfg(test)]
#[derive(Debug, Eq, PartialEq)]
pub(crate) struct PageViewEventRef<'a> {
    pub(crate) event_time_millis: i64,
    pub(crate) path: &'a str,
}

pub(crate) struct CreateEvent {
    pub(crate) event_time_millis: i64,
    pub(crate) client_id: Id128,
    pub(crate) session_id: Id128,
}

#[cfg(test)]
#[derive(Debug, Eq, PartialEq)]
pub(crate) enum StoredEventRef<'a> {
    SessionCreated {
        event_time_millis: i64,
        client_id: Id128,
        session_id: Id128,
        path: &'a str,
        referrer: Option<&'a str>,
        user_agent: Option<&'a str>,
        language: Option<&'a str>,
        timezone: Option<&'a str>,
        device_width: i32,
        device_height: i32,
    },
    SessionEnded {
        event_time_millis: i64,
        reason: SessionEndReason,
    },
    PageView(PageViewEventRef<'a>),
}

pub(crate) fn validate_event(
    payload: Bytes,
    server_time_millis: i64,
    max_clock_skew: Duration,
) -> Result<ValidatedEvent, String> {
    let mut offset = 0usize;
    let event_time = read_long(&payload, &mut offset, "event_time_millis")?;
    validate_clock_skew(event_time, server_time_millis, max_clock_skew)?;
    let event_type = read_int(&payload, &mut offset, "event_type")?;
    let kind = match event_type {
        EVENT_TYPE_PAGE_VIEW => {
            read_utf8_string(&payload, &mut offset, MAX_PATH_BYTES, "path")?;
            EventKind::PageView
        }
        EVENT_TYPE_SESSION_ENDED => {
            let reason = read_int(&payload, &mut offset, "session_end_reason")?;
            SessionEndReason::from_client_code(reason)?;
            EventKind::SessionEnded
        }
        _ => return Err("unsupported event_type".to_string()),
    };
    if offset != payload.len() {
        return Err("payload has trailing bytes".to_string());
    }
    Ok(ValidatedEvent { kind, encoded: payload })
}

pub(crate) fn validate_create_event(
    payload: Bytes,
    server_time_millis: i64,
    max_clock_skew: Duration,
) -> Result<(CreateEvent, ValidatedEvent), String> {
    let mut offset = 0usize;
    let event_time_millis = read_long(&payload, &mut offset, "event_time_millis")?;
    validate_clock_skew(event_time_millis, server_time_millis, max_clock_skew)?;
    if read_int(&payload, &mut offset, "event_type")? != EVENT_TYPE_SESSION_CREATED {
        return Err("expected session-created event".to_string());
    }
    let client_id = read_id(&payload, &mut offset, "client_id")?;
    let session_id = read_id(&payload, &mut offset, "session_id")?;
    read_utf8_string(&payload, &mut offset, MAX_PATH_BYTES, "path")?;
    read_optional_utf8_string(&payload, &mut offset, MAX_REFERRER_BYTES, "referrer")?;
    read_optional_utf8_string(&payload, &mut offset, MAX_USER_AGENT_BYTES, "user_agent")?;
    read_optional_utf8_string(&payload, &mut offset, MAX_LANGUAGE_BYTES, "language")?;
    read_optional_utf8_string(&payload, &mut offset, MAX_TIMEZONE_BYTES, "timezone")?;
    read_device_dimension(&payload, &mut offset, "device_width")?;
    read_device_dimension(&payload, &mut offset, "device_height")?;
    if offset != payload.len() {
        return Err("payload has trailing bytes".to_string());
    }
    Ok((
        CreateEvent { event_time_millis, client_id, session_id },
        ValidatedEvent { kind: EventKind::SessionCreated, encoded: payload },
    ))
}

pub(crate) fn encode_session_ended(
    event_time_millis: i64,
    reason: SessionEndReason,
) -> Vec<u8> {
    let mut output = Vec::with_capacity(20);
    encode_long(event_time_millis, &mut output);
    encode_long(i64::from(EVENT_TYPE_SESSION_ENDED), &mut output);
    encode_long(i64::from(reason.code()), &mut output);
    output
}

#[cfg(test)]
pub(crate) fn parse_stored_event_at<'a>(
    payload: &'a [u8],
    offset: &mut usize,
) -> Result<StoredEventRef<'a>, String> {
    let event_time_millis = read_long(payload, offset, "event_time_millis")?;
    let event_type = read_int(payload, offset, "event_type")?;
    match event_type {
        EVENT_TYPE_SESSION_CREATED => {
            let bytes = read_bytes(payload, offset, ID_BYTES, "client_id")?;
            let mut client_id = [0u8; ID_BYTES];
            client_id.copy_from_slice(bytes);
            let session_id = read_id(payload, offset, "session_id")?;
            let path = read_utf8_string(payload, offset, MAX_PATH_BYTES, "path")?;
            let referrer = read_optional_utf8_string(payload, offset, MAX_REFERRER_BYTES, "referrer")?;
            let user_agent = read_optional_utf8_string(payload, offset, MAX_USER_AGENT_BYTES, "user_agent")?;
            let language = read_optional_utf8_string(payload, offset, MAX_LANGUAGE_BYTES, "language")?;
            let timezone = read_optional_utf8_string(payload, offset, MAX_TIMEZONE_BYTES, "timezone")?;
            let device_width = read_device_dimension(payload, offset, "device_width")?;
            let device_height = read_device_dimension(payload, offset, "device_height")?;
            Ok(StoredEventRef::SessionCreated {
                event_time_millis,
                client_id: Id128::from_bytes(client_id)?,
                session_id,
                path,
                referrer,
                user_agent,
                language,
                timezone,
                device_width,
                device_height,
            })
        }
        EVENT_TYPE_SESSION_ENDED => {
            let reason = read_int(payload, offset, "session_end_reason")?;
            let reason = match reason {
                1 => SessionEndReason::Timeout,
                2 => SessionEndReason::VisibilityChange,
                3 => SessionEndReason::PageHide,
                4 => SessionEndReason::Shutdown,
                _ => return Err("unsupported session_end_reason".to_string()),
            };
            Ok(StoredEventRef::SessionEnded {
                event_time_millis,
                reason,
            })
        }
        EVENT_TYPE_PAGE_VIEW => {
            let path = read_utf8_string(payload, offset, MAX_PATH_BYTES, "path")?;
            Ok(StoredEventRef::PageView(PageViewEventRef {
                event_time_millis,
                path,
            }))
        }
        _ => Err("unsupported event_type".to_string()),
    }
}

fn read_id(payload: &[u8], offset: &mut usize, field_name: &str) -> Result<Id128, String> {
    let bytes = read_bytes(payload, offset, ID_BYTES, field_name)?;
    let mut id = [0u8; ID_BYTES];
    id.copy_from_slice(bytes);
    Id128::from_bytes(id)
}

fn read_device_dimension(
    payload: &[u8],
    offset: &mut usize,
    field_name: &str,
) -> Result<i32, String> {
    let value = read_int(payload, offset, field_name)?;
    if !(0..=MAX_DEVICE_DIMENSION).contains(&value) {
        return Err(format!("{field_name} must be between 0 and {MAX_DEVICE_DIMENSION}"));
    }
    Ok(value)
}

pub(crate) fn validate_clock_skew(
    client_millis: i64,
    server_millis: i64,
    max_clock_skew: Duration,
) -> Result<(), String> {
    let allowed = i128::try_from(max_clock_skew.as_millis())
        .map_err(|_| "max clock skew exceeds signed range".to_string())?;
    let difference = (i128::from(client_millis) - i128::from(server_millis)).abs();
    if difference > allowed {
        return Err("event timestamp exceeds allowed clock skew".to_string());
    }
    Ok(())
}

pub(crate) fn read_long(
    payload: &[u8],
    offset: &mut usize,
    field_name: &str,
) -> Result<i64, String> {
    let encoded = read_var_u64(payload, offset, field_name)?;
    Ok(((encoded >> 1) as i64) ^ -((encoded & 1) as i64))
}

pub(crate) fn encode_long(value: i64, output: &mut Vec<u8>) {
    let mut encoded = (value.wrapping_shl(1) ^ (value >> 63)) as u64;
    while encoded & !0x7f != 0 {
        output.push((encoded as u8 & 0x7f) | 0x80);
        encoded >>= 7;
    }
    output.push(encoded as u8);
}

fn read_int(payload: &[u8], offset: &mut usize, field_name: &str) -> Result<i32, String> {
    let value = read_long(payload, offset, field_name)?;
    i32::try_from(value).map_err(|_| format!("{field_name} exceeds int range"))
}

fn read_var_u64(payload: &[u8], offset: &mut usize, field_name: &str) -> Result<u64, String> {
    let mut value = 0u64;
    for byte_index in 0..10usize {
        let byte = *payload
            .get(*offset)
            .ok_or_else(|| format!("{field_name} is truncated"))?;
        *offset = (*offset).saturating_add(1);

        if byte_index == 9 && byte & 0xfe != 0 {
            return Err(format!("{field_name} exceeds long range"));
        }
        value |= u64::from(byte & 0x7f) << (byte_index * 7);
        if byte & 0x80 == 0 {
            return Ok(value);
        }
    }
    Err(format!("{field_name} exceeds long range"))
}

fn read_string_length(
    payload: &[u8],
    offset: &mut usize,
    max_len: usize,
    field_name: &str,
) -> Result<usize, String> {
    let field_len = read_long(payload, offset, field_name)?;
    if field_len < 0 {
        return Err(format!("{field_name} length cannot be negative"));
    }
    let field_len = usize::try_from(field_len)
        .map_err(|_| format!("{field_name} length exceeds platform range"))?;
    if field_len > max_len {
        return Err(format!("{field_name} exceeds max length"));
    }
    Ok(field_len)
}

fn read_utf8_string<'a>(
    payload: &'a [u8],
    offset: &mut usize,
    max_len: usize,
    field_name: &str,
) -> Result<&'a str, String> {
    let field_len = read_string_length(payload, offset, max_len, field_name)?;
    if field_len == 0 {
        return Err(format!("{field_name} cannot be empty"));
    }
    let bytes = read_bytes(payload, offset, field_len, field_name)?;
    std::str::from_utf8(bytes).map_err(|_| format!("{field_name} is not valid utf-8"))
}

fn read_optional_utf8_string<'a>(
    payload: &'a [u8],
    offset: &mut usize,
    max_len: usize,
    field_name: &str,
) -> Result<Option<&'a str>, String> {
    let field_len = read_string_length(payload, offset, max_len, field_name)?;
    if field_len == 0 {
        return Ok(None);
    }
    let bytes = read_bytes(payload, offset, field_len, field_name)?;
    std::str::from_utf8(bytes)
        .map(Some)
        .map_err(|_| format!("{field_name} is not valid utf-8"))
}

fn read_bytes<'a>(
    payload: &'a [u8],
    offset: &mut usize,
    length: usize,
    field_name: &str,
) -> Result<&'a [u8], String> {
    if payload.len().saturating_sub(*offset) < length {
        return Err(format!("{field_name} bytes are truncated"));
    }
    let bytes = &payload[*offset..*offset + length];
    *offset += length;
    Ok(bytes)
}
