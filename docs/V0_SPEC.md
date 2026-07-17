# TinyAnalytics V0 ingress contract

## HTTP API

All routes require a write token through `access_token` or a bearer authorization header.

### Create session

```text
POST /v0/sessions
```

The response contains:

```json
{
  "session_id": 123,
  "expires_at_millis": 1700000060000,
  "ttl_seconds": 60,
  "heartbeat_interval_seconds": 20
}
```

The service returns `429` if no session slot is available.

### Ingest event

```text
POST /v0/events
Content-Type: application/octet-stream
```

The maximum body is 1 KiB. Larger bodies return `413`. A full session channel returns `429`; a closed or unknown session returns `410`.

The first byte is the event type:

- `1`: page view
- `2`: heartbeat

Page-view payload fields, little-endian:

1. `event_time_millis: i64`
2. `session_id: u64`
3. `path_length: u16`
4. UTF-8 path bytes
5. `referrer_length: u16`
6. optional UTF-8 referrer bytes

Heartbeat payload fields, little-endian:

1. `event_time_millis: i64`
2. `session_id: u64`

Page views return `202`. Heartbeats return the session ID and renewed expiry.

## Persistent records

Example page view:

```json
{"schema_version":1,"type":"page_view","event_time":1700000000000,"ingestion_sequence":1,"path":"/pricing","referrer":"https://example.com"}
```

The last line is always a session-ended record:

```json
{"schema_version":1,"type":"session_ended","event_time":1700000060000,"ingestion_sequence":2,"last_activity_at":1700000000000,"ended_at":1700000060000,"reason":"ttl"}
```

Heartbeats never become persistent records.

## Manifest

Example entry:

```json
{"schema_version":1,"session_id":123,"relative_path":"sessions/2023/11/14/123.jsonl","started_at":1700000000000,"ended_at":1700000060000,"byte_length":312}
```

Manifest appearance means the referenced session file is closed and immutable.
