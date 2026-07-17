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
- Closure then appends one final `session_ended` record, closes the file, moves it into the completed-session tree, and releases the slot.
- Once closure begins, a queued command is drained but does not reopen the session.

## Session storage

Each session is written to:

```text
sessions/YYYY/MM/DD/T{HHMMSS}-{session_id}.jsonl
```

The partition and filename time use the session's UTC start time. Records use a versioned envelope. The first `session_started` record contains the session ID and exact start time. A page-view record contains its event time, ingestion sequence, path, and optional referrer. The final `session_ended` record contains `last_activity_at`, `ended_at`, and a close reason.

The owner encodes directly into its 256 KiB buffer. When full, it creates `temp/{session_id}.jsonl` with create-new semantics, exclusively locks it, writes the bytes, clears the existing allocation, and continues. A spill may split a JSON record because active files are never published.

## Publication

After final writes complete, the session owner closes the temporary file and renames it into its final date partition. The temporary directory and completed-session tree share one storage root and must remain on the same filesystem. A final path collision is treated as an error rather than replacing an existing session.

Directory membership is the publication contract. Projection readers only inspect `sessions`; every visible JSONL file there is complete and immutable. The tree is a publication set rather than an ordered log because a later-started session may close before an earlier-started session.

Publication uses successful direct writes and file-handle close. It does not call `flush`, `fsync`, `sync_data`, or `sync_all`, and therefore makes no sudden-power-loss durability promise.

## Failure behavior

An unexpected process exit may lose unpublished sessions and leave temporary files. This is accepted. A separate cleanup command removes unlocked files from `temp` after they have remained unmodified for ten minutes. Exclusive per-file locks prevent cleanup from deleting a long-lived session that has already spilled but remains active through pings.

A serialization or write failure poisons only that session. It stops accepting commands, remains unpublished, emits a bounded diagnostic, and releases its slot without retrying a partial record.

An operating-system lock prevents two ingress processes from sharing a storage root.

## Read path

Ingress does not compute aggregates or serve historical summaries. A separate process lists completed session files and compiles projections. Its memory is outside the ingress budget. Because path order is start-time order rather than publication order, an incremental reader must retain processed session IDs or its own external processed-file index instead of using the greatest path as a cursor.
