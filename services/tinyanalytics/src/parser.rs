use crate::models::{IngestEvent, KeepAliveEvent, PageViewEvent};

const EVENT_TYPE_PAGE_VIEW: i32 = 1;
const EVENT_TYPE_KEEPALIVE: i32 = 2;

pub(crate) fn parse_ingest_event(session_id: u64, payload: &[u8]) -> Result<IngestEvent, String> {
    let mut offset = 0usize;
    let event_type = read_int(payload, &mut offset, "event_type")?;
    let event_payload = &payload[offset..];

    match event_type {
        EVENT_TYPE_PAGE_VIEW => {
            parse_page_view_event(session_id, event_payload).map(IngestEvent::PageView)
        }
        EVENT_TYPE_KEEPALIVE => {
            parse_keepalive_event(session_id, event_payload).map(IngestEvent::KeepAlive)
        }
        _ => Err("unsupported event_type".to_string()),
    }
}

pub(crate) fn parse_page_view_event(
    session_id: u64,
    payload: &[u8],
) -> Result<PageViewEvent, String> {
    let mut offset = 0usize;

    let event_time_millis = read_long(payload, &mut offset, "event_time_millis")?;
    let path = read_utf8_string(payload, &mut offset, 2048, "path")?;
    let referrer = read_optional_utf8_string(payload, &mut offset, 4096, "referrer")?;

    if offset != payload.len() {
        return Err("payload has trailing bytes".to_string());
    }

    Ok(PageViewEvent {
        event_time_millis,
        session_id,
        path,
        referrer,
    })
}

pub(crate) fn parse_keepalive_event(
    session_id: u64,
    payload: &[u8],
) -> Result<KeepAliveEvent, String> {
    let mut offset = 0usize;
    let event_time_millis = read_long(payload, &mut offset, "event_time_millis")?;

    if offset != payload.len() {
        return Err("payload has trailing bytes".to_string());
    }

    Ok(KeepAliveEvent {
        event_time_millis,
        session_id,
    })
}

fn read_int(payload: &[u8], offset: &mut usize, field_name: &str) -> Result<i32, String> {
    let value = read_long(payload, offset, field_name)?;
    i32::try_from(value).map_err(|_| format!("{field_name} exceeds int range"))
}

fn read_long(payload: &[u8], offset: &mut usize, field_name: &str) -> Result<i64, String> {
    let encoded = read_var_u64(payload, offset, field_name)?;
    Ok(((encoded >> 1) as i64) ^ -((encoded & 1) as i64))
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

fn read_utf8_string(
    payload: &[u8],
    offset: &mut usize,
    max_len: usize,
    field_name: &str,
) -> Result<String, String> {
    let field_len = read_string_length(payload, offset, max_len, field_name)?;
    if field_len == 0 {
        return Err(format!("{field_name} cannot be empty"));
    }
    if payload.len().saturating_sub(*offset) < field_len {
        return Err(format!("{field_name} bytes are truncated"));
    }

    let bytes = &payload[*offset..*offset + field_len];
    *offset += field_len;

    std::str::from_utf8(bytes)
        .map(|value| value.to_string())
        .map_err(|_| format!("{field_name} is not valid utf-8"))
}

fn read_optional_utf8_string(
    payload: &[u8],
    offset: &mut usize,
    max_len: usize,
    field_name: &str,
) -> Result<Option<String>, String> {
    let field_len = read_string_length(payload, offset, max_len, field_name)?;
    if field_len == 0 {
        return Ok(None);
    }
    if payload.len().saturating_sub(*offset) < field_len {
        return Err(format!("{field_name} bytes are truncated"));
    }

    let bytes = &payload[*offset..*offset + field_len];
    *offset += field_len;

    std::str::from_utf8(bytes)
        .map(|value| Some(value.to_string()))
        .map_err(|_| format!("{field_name} is not valid utf-8"))
}
