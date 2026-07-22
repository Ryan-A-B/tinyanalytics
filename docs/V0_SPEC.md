# TinyAnalytics ingress contract

All API responses include `Cache-Control: no-store`. All routes require a write JWT through `access_token` or `Authorization: Bearer`. Request bodies are limited to 1024 bytes before parsing. Client event timestamps must be within two minutes of server receipt time.

Events start with Avro-style zig-zag `event_time_millis: long` and `event_type: int`. Strings are UTF-8 prefixed by a zig-zag `long` byte length.

## Create

`POST /sessions` accepts one complete client-authored branch-1 event: timestamp, type `1`, 16 fixed client-ID bytes, 16 fixed session-ID bytes, initial path, initial referrer, raw user agent, primary language, IANA timezone, screen width, and screen height. IDs must be nonzero. Empty optional strings and zero dimensions mean unavailable. The exact body becomes the first stored object. A new session or exact active retry returns `201`; conflicting reuse returns `409`; no capacity returns `503`.

## Events

`POST /sessions/{session_id}/events` accepts either:

- Branch `3`: timestamp and path string. Referrer belongs only to branch `1`.
- Branch `2`: timestamp and reason int. Clients may use `2` visibility change or `3` page hide. Reasons `1` timeout and `4` shutdown are server-only.

Accepted mailbox admission returns `202`. Unknown, closing, or closed sessions return `404`. A full supervisor or worker queue returns `503`. Ingress never returns `429`.

`POST /sessions/{session_id}/ping` requires an empty body, returns `202` on admission, resets TTL, and stores nothing. There is no separate close route.

## Completed block

```text
object_count: long
payload_size: long
objects: payload_size bytes
```

Objects use branches `1` session created, `2` session ended, and `3` page view. Client bodies are retained byte-for-byte. Timeout and shutdown terminals use server time. Every published block has exactly one terminal object last.

Publication writes `temp/{session_id}.block` and atomically renames it to `sessions/YYYY/MM/DD/T{HHMMSS}-{session_id}.avro`, using UTC server create-receipt time. Appearance under `sessions` means complete and immutable.
