const EVENT_TYPE_PAGE_VIEW: i32 = 0;

#[derive(Debug, Eq, PartialEq)]
pub(crate) struct PageViewEventRef<'a> {
    pub(crate) event_time_millis: i64,
    pub(crate) path: &'a str,
    pub(crate) referrer: Option<&'a str>,
}

pub(crate) fn validate_event(payload: &[u8]) -> Result<PageViewEventRef<'_>, String> {
    let mut offset = 0usize;
    let event = parse_event_at(payload, &mut offset)?;
    if offset != payload.len() {
        return Err("payload has trailing bytes".to_string());
    }
    Ok(event)
}

pub(crate) fn parse_event_at<'a>(
    payload: &'a [u8],
    offset: &mut usize,
) -> Result<PageViewEventRef<'a>, String> {
    let event_time_millis = read_long(payload, offset, "event_time_millis")?;
    let event_type = read_int(payload, offset, "event_type")?;
    if event_type != EVENT_TYPE_PAGE_VIEW {
        return Err("unsupported event_type".to_string());
    }
    let path = read_utf8_string(payload, offset, 2048, "path")?;
    let referrer = read_optional_utf8_string(payload, offset, 4096, "referrer")?;
    Ok(PageViewEventRef {
        event_time_millis,
        path,
        referrer,
    })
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
