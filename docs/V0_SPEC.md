# TinyAnalytics V0 ingress contract

## HTTP API

All routes require a write token through `access_token` or a bearer authorization header.

### Create session

```text
POST /sessions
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
POST /sessions/{session_id}/events
Content-Type: application/octet-stream
```

The maximum body is 1 KiB. Larger bodies return `413`. A full session channel returns `429`; a closed or unknown session returns `410`.

The binary body loosely follows Avro primitive encoding without publishing or embedding a schema:

- `int` and `long` values use variable-length zig-zag encoding.
- A string is UTF-8 bytes prefixed by its byte length encoded as a `long`.

The first value is an `int` event type:

- `1`: page view
- `2`: heartbeat

Page-view fields:

1. `event_type: int`
2. `event_time_millis: long`
3. `path: string`
4. `referrer: string`; an empty string means no referrer

Heartbeat fields:

1. `event_type: int`
2. `event_time_millis: long`

The session ID comes from the request path and is not repeated in either binary event body.

Page views return `202`. Heartbeats return the session ID and renewed expiry.

## Persistent records

The first line is a session-started record:

```json
{"schema_version":1,"type":"session_started","event_time":1700000000000,"ingestion_sequence":0,"session_id":123,"started_at":1700000000000}
```

Example page view:

```json
{"schema_version":1,"type":"page_view","event_time":1700000000000,"ingestion_sequence":1,"path":"/pricing","referrer":"https://example.com"}
```

The last line is always a session-ended record:

```json
{"schema_version":1,"type":"session_ended","event_time":1700000060000,"ingestion_sequence":2,"last_activity_at":1700000000000,"ended_at":1700000060000,"reason":"ttl"}
```

Heartbeats never become persistent records.

## Publication

Active and spilled sessions use:

```text
temp/{session_id}.jsonl
```

After appending `session_ended` and closing the file, ingress renames it to:

```text
sessions/YYYY/MM/DD/T{HHMMSS}-{session_id}.jsonl
```

The path date and time are the UTC session start time. Appearance under `sessions` means the file is complete and immutable.
