use crate::models::{IngestEvent, KeepAliveEvent, PageViewEvent};

const EVENT_TYPE_PAGE_VIEW: u8 = 1;
const EVENT_TYPE_KEEPALIVE: u8 = 2;

pub(crate) fn parse_ingest_event(payload: &[u8]) -> Result<IngestEvent, String> {
    if payload.is_empty() {
        return Err("missing event_type".to_string());
    }

    let event_type = payload[0];
    let event_payload = &payload[1..];

    match event_type {
        EVENT_TYPE_PAGE_VIEW => parse_page_view_event(event_payload).map(IngestEvent::PageView),
        EVENT_TYPE_KEEPALIVE => parse_keepalive_event(event_payload).map(IngestEvent::KeepAlive),
        _ => Err("unsupported event_type".to_string()),
    }
}

pub(crate) fn parse_page_view_event(payload: &[u8]) -> Result<PageViewEvent, String> {
    if payload.len() >= 16 {
        parse_page_view_event_with_session(payload)
    } else {
        parse_page_view_event_legacy(payload)
    }
}

fn parse_page_view_event_with_session(payload: &[u8]) -> Result<PageViewEvent, String> {
    let mut offset = 0usize;

    let event_time_millis = read_i64_le(payload, &mut offset)?;
    let session_id = read_u64_le(payload, &mut offset)?;
    let path = read_utf8_string(payload, &mut offset, 2048, "path")?;
    let referrer = read_optional_utf8_string(payload, &mut offset, 4096, "referrer")?;

    if offset != payload.len() {
        return Err("payload has trailing bytes".to_string());
    }

    Ok(PageViewEvent {
        event_time_millis,
        session_id: Some(session_id),
        path,
        referrer,
    })
}

fn parse_page_view_event_legacy(payload: &[u8]) -> Result<PageViewEvent, String> {
    let mut offset = 0usize;

    let event_time_millis = read_i64_le(payload, &mut offset)?;
    let path = read_utf8_string(payload, &mut offset, 2048, "path")?;
    let referrer = read_optional_utf8_string(payload, &mut offset, 4096, "referrer")?;

    if offset != payload.len() {
        return Err("payload has trailing bytes".to_string());
    }

    Ok(PageViewEvent {
        event_time_millis,
        session_id: None,
        path,
        referrer,
    })
}

pub(crate) fn parse_keepalive_event(payload: &[u8]) -> Result<KeepAliveEvent, String> {
    let mut offset = 0usize;
    let event_time_millis = read_i64_le(payload, &mut offset)?;
    let session_id = read_u64_le(payload, &mut offset)?;

    if offset != payload.len() {
        return Err("payload has trailing bytes".to_string());
    }

    Ok(KeepAliveEvent {
        event_time_millis,
        session_id,
    })
}

fn read_i64_le(payload: &[u8], offset: &mut usize) -> Result<i64, String> {
    if payload.len().saturating_sub(*offset) < 8 {
        return Err("missing i64 field".to_string());
    }
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&payload[*offset..*offset + 8]);
    *offset += 8;
    Ok(i64::from_le_bytes(bytes))
}

fn read_u16_le(payload: &[u8], offset: &mut usize) -> Result<u16, String> {
    if payload.len().saturating_sub(*offset) < 2 {
        return Err("missing u16 field".to_string());
    }
    let mut bytes = [0u8; 2];
    bytes.copy_from_slice(&payload[*offset..*offset + 2]);
    *offset += 2;
    Ok(u16::from_le_bytes(bytes))
}

fn read_u64_le(payload: &[u8], offset: &mut usize) -> Result<u64, String> {
    if payload.len().saturating_sub(*offset) < 8 {
        return Err("missing u64 field".to_string());
    }
    let mut bytes = [0u8; 8];
    bytes.copy_from_slice(&payload[*offset..*offset + 8]);
    *offset += 8;
    Ok(u64::from_le_bytes(bytes))
}

fn read_utf8_string(
    payload: &[u8],
    offset: &mut usize,
    max_len: usize,
    field_name: &str,
) -> Result<String, String> {
    let field_len = read_u16_le(payload, offset)? as usize;
    if field_len == 0 {
        return Err(format!("{field_name} cannot be empty"));
    }
    if field_len > max_len {
        return Err(format!("{field_name} exceeds max length"));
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
    let field_len = read_u16_le(payload, offset)? as usize;
    if field_len == 0 {
        return Ok(None);
    }
    if field_len > max_len {
        return Err(format!("{field_name} exceeds max length"));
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
