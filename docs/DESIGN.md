# TinyAnalytics ingress design

## Constraint

The release benchmark is 32 concurrent sessions in less than 32 MiB RSS. Each live session owns one reusable 256 KiB byte buffer, for an 8 MiB session-buffer budget. The runtime, HTTP server, channels, file handles, serialization, and diagnostics must fit in the remaining 24 MiB.

The pool size is configurable. The 32 MiB target applies to the 32-session configuration rather than acting as a runtime memory limiter for larger configurations.

## Ingress ownership

- The HTTP body layer rejects event bodies over 1 KiB.
- The session registry has a fixed capacity and never evicts.
- A new session is rejected with `429` when every slot is reserved.
- Each session has an eight-command channel and one async owner task.
- The owner task exclusively owns its byte buffer and session file handle.
- HTTP handlers use non-blocking channel sends. A full channel returns `429`.
- There is no global worker queue.

## Session lifecycle

- Visible pages ping every 20 seconds.
- Each session task has one 60-second inactivity timer.
- An accepted event or ping updates the server-side `last_activity_at` and resets the timer.
- Pings are control messages and do not create JSONL records.
- On TTL expiry or shutdown, routing is removed, the receiver is closed, and already queued commands are drained.
- Closure then appends one final `session_ended` record, closes the file, publishes the manifest entry, and releases the slot.
- Once closure begins, a queued command is drained but does not reopen the session.

## Session storage

Each session is written to:

```text
sessions/YYYY/MM/DD/{session_id}.jsonl
```

The partition is the session's UTC start date. Records use a versioned envelope. A page-view record contains its event time, ingestion sequence, path, and optional referrer. The final `session_ended` record contains `last_activity_at`, `ended_at`, and a close reason.

The owner encodes directly into its 256 KiB buffer. When full, it creates the file with create-new semantics, writes the bytes, clears the existing allocation, and continues. A spill may split a JSON record because active files are never published.

## Publication

One manifest task exclusively appends `manifest.jsonl`. A manifest entry is written only after the complete session file has been closed. It contains schema version, session ID, relative path, UTC start and end times, and byte length.

Publication uses successful direct writes and file-handle close. It does not call `flush`, `fsync`, `sync_data`, or `sync_all`, and therefore makes no sudden-power-loss durability promise.

Readers consume only newline-terminated manifest entries. Ingress truncates an incomplete final manifest line on startup.

## Failure behavior

An unexpected process exit may lose unpublished sessions and leave unmanifested files. This is accepted. A separate cleanup command removes unmanifested files that have remained unmodified for ten minutes.

A serialization or write failure poisons only that session. It stops accepting commands, remains unpublished, emits a bounded diagnostic, and releases its slot without retrying a partial record.

An operating-system lock prevents two ingress processes from sharing a storage root.

## Read path

Ingress does not compute aggregates or serve historical summaries. A separate process reads the manifest and completed session files and compiles projections. Its memory is outside the ingress budget.
