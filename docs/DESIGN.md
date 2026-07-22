# TinyAnalytics ingress design

TinyAnalytics is a write-only HTTP ingress. At startup it creates 32 persistent Tokio workers. Each owns one touched, reusable 256 KiB buffer and handles sessions sequentially for its entire lifetime. A single supervisor owns stable worker IDs, the active-session map, the idle queue, and every worker sender. Handlers communicate only with the supervisor.

The channel topology is one bounded handler-to-supervisor MPSC, one bounded worker-to-supervisor lifecycle MPSC, and one bounded supervisor-to-worker MPSC per worker. The supervisor prioritizes lifecycle events. Normal routing uses non-blocking sends. Admission to a worker mailbox is the HTTP success boundary; it does not claim that storage is complete.

An idle worker receives `Activate`, clears its retained buffer, records the server receipt time and IDs, and appends the exact client create event. That event contains the initial page view, referrer, raw user agent, language, timezone, and screen dimensions. Later page views contain only their path. Events reset the 60-second TTL; empty pings reset it without adding an object. A client terminal, timeout, or shutdown causes `RequestClose`. The supervisor removes routing, changes the worker to closing, and sends `CloseGranted` through the same FIFO mailbox. Once close is requested, the worker discards events and pings until the grant. The terminal is appended exactly once and last.

Workers reuse their allocation after publication or a recoverable session storage failure. Recoverable abandonment drops open handles and removes that session's spool and publishing files; locked startup cleanup remains the fallback after crashes or failed deletion. Unexpected worker return or panic is fatal to the service. Graceful shutdown first stops HTTP intake, then shuts down and joins every worker inside the configured ten-second total bound.

## Storage

Small sessions remain entirely in their worker buffer. Crossing 256 KiB lazily creates `temp/{session_id}.events`. Closure writes a header and copies the raw spool into `temp/{session_id}.block`, closes it, and atomically renames it to:

```text
sessions/YYYY/MM/DD/T{HHMMSS}-{session_id}.avro
```

The UTC path uses server create-receipt time. A completed block is `object_count: long`, `payload_size: long`, then the concatenated objects. The exact client create object is first and one client or server terminal is last. The format uses Avro-inspired zig-zag primitives but is not an Avro Object Container File.

Directory membership is the immutable publication signal. There are no explicit sync calls. On startup the service creates the root, acquires its exclusive process-lifetime lock, deletes all `temp` contents, recreates an empty `temp`, validates configuration, and only then starts workers. It never recovers temporary sessions.

Completed files are copied over SSH for projection elsewhere. Ingress has no read scope, read token, history API, projection, or cleanup command.
