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
- Pings are control messages and do not create stored objects.
- On TTL expiry or shutdown, routing is removed, the receiver is closed, and already queued commands are drained.
- Closure writes the block header, copies the raw event spool into the completed block, closes the file, moves it into the completed-session tree, and releases the slot.
- Once closure begins, a queued command is drained but does not reopen the session.

## Session storage

Each session is written to:

```text
sessions/YYYY/MM/DD/T{HHMMSS}-{session_id}.avro
```

The partition and filename time use the session's UTC start time. Each file is one block:

1. `object_count: long`
2. `payload_size: long`
3. `objects: payload_size bytes`

The objects are the validated HTTP event bodies concatenated without transformation. A page-view object is `event_time_millis: long`, `type: int` (union branch `0`), `path: string`, and `referrer: string`. An empty referrer means no referrer. This is an Avro-inspired, schema-less format, not an Avro Object Container File.

The owner appends accepted body bytes directly to its 256 KiB buffer. When full, it creates `temp/{session_id}.events` with create-new semantics, exclusively locks it, writes the bytes, clears the existing allocation, and continues. A spill may split an object because active files are never published.

## Publication

The count and size are unknown while events arrive. On close, the session owner spills its tail, creates and locks `temp/{session_id}.block`, writes the header, streams the raw spool behind it with a small fixed copy buffer, and closes the block. It then renames the block into its final date partition and removes the raw spool. The temporary directory and completed-session tree share one storage root and must remain on the same filesystem. A final path collision is treated as an error rather than replacing an existing session.

Directory membership is the publication contract. Projection readers only inspect `sessions`; every visible block there is complete and immutable. The tree is a publication set rather than an ordered log because a later-started session may close before an earlier-started session.

Publication uses successful direct writes and file-handle close. It does not call `flush`, `fsync`, `sync_data`, or `sync_all`, and therefore makes no sudden-power-loss durability promise.

## Failure behavior

An unexpected process exit may lose unpublished sessions and leave temporary files. This is accepted. A separate cleanup command removes unlocked files from `temp` after they have remained unmodified for ten minutes. Exclusive per-file locks prevent cleanup from deleting a long-lived session that has already spilled but remains active through pings.

A validation or write failure poisons only that session. It stops accepting commands, remains unpublished, emits a bounded diagnostic, and releases its slot without retrying a partial object.

An operating-system lock prevents two ingress processes from sharing a storage root.

## Read path

Ingress does not compute aggregates or serve historical summaries. A separate process lists completed session files and compiles projections. Its memory is outside the ingress budget. Because path order is start-time order rather than publication order, an incremental reader must retain processed session IDs or its own external processed-file index instead of using the greatest path as a cursor.
