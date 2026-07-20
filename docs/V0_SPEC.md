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

Every event starts with:

1. `event_time_millis: long`
2. `type: int`, representing an Avro-style union branch

The only current branch is page view at index `0`. Its record fields are:

1. `path: string`
2. `referrer: string`; an empty string means no referrer

The session ID comes from the request path and is not repeated in the body. Ingress validates the body in place and enqueues the original bytes. A valid page view returns `202`.

### Keep session alive

```text
POST /sessions/{session_id}/ping
```

The request has an empty body. An accepted ping renews the server-side inactivity deadline and returns the session ID and renewed expiry. It does not add an object to the completed file.

## Completed session block

Each completed session is one binary block:

1. `object_count: long`
2. `payload_size: long`
3. `objects: payload_size bytes`

The payload is the accepted event bodies concatenated byte-for-byte in acceptance order. Because each event is self-delimiting under the implicit field contract, a reader can decode exactly `object_count` objects and verify that it consumed `payload_size` bytes.

The `.avro` suffix indicates Avro-style primitive encoding. The file is not an Avro Object Container File: it has no magic bytes, embedded schema, codec, or synchronization marker.

There are no persisted session-started or session-ended objects. The final path retains the server-side session start time; ping activity and the exact close time are not persisted.

## Publication

Raw active event bytes spill to:

```text
temp/{session_id}.events
```

At close, ingress writes the header and raw payload to:

```text
temp/{session_id}.block
```

After closing that file, ingress renames it to:

```text
sessions/YYYY/MM/DD/T{HHMMSS}-{session_id}.avro
```

The path date and time are the UTC session start time. Appearance under `sessions` means the file is complete and immutable.
