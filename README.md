# TinyAnalytics

TinyAnalytics is a small, self-hosted analytics ingress for websites that do not want to send telemetry to a cloud analytics provider.

The ingress is intentionally write-only. It stores each completed session as an immutable JSONL file and publishes it by moving it from a temporary directory into a date-partitioned session directory. A separate process can periodically compile reporting projections.

## Repository structure

- `services/tinyanalytics`: Rust ingress service
- `web/tracker-script`: drop-in browser tracker
- `docs`: storage and API contracts

The latest measured release baseline is in `docs/MEMORY_BENCHMARK.md`.

## Run locally

```bash
cd services/tinyanalytics
ANALYTICS_JWT_SECRET=development-secret cargo run -- serve
```

Endpoints:

- `POST /sessions`: create a session
- `POST /sessions/{session_id}/events`: append a binary page view or heartbeat to a session

The former summary routes are no longer served by ingress. Reporting belongs in a separate projection process.

## Configuration

- `ANALYTICS_JWT_SECRET`: required token signing secret
- `ANALYTICS_HOST`: bind host, default `0.0.0.0`
- `ANALYTICS_PORT`: bind port, default `9000`
- `ANALYTICS_DATA_DIR`: storage root, default `./data`
- `ANALYTICS_MAX_SESSIONS`: active-session pool size, default `32`
- `ANALYTICS_SESSION_TTL_SECONDS`: inactivity TTL, default and minimum `60`

The browser heartbeat interval is fixed at 20 seconds. Each session channel holds eight commands and each HTTP event body is limited to 1 KiB.

Binary event bodies use Avro-style primitive encodings without an embedded or published schema: zig-zag variable-length `int` and `long` values, and UTF-8 strings prefixed by a `long` byte length.

## Storage

Session files use the session's UTC start date:

```text
data/
  temp/{session_id}.jsonl
  sessions/YYYY/MM/DD/T{HHMMSS}-{session_id}.jsonl
```

The partition and filename time use the session's UTC start time. A session begins with `session_started` and ends with `session_ended`. Heartbeats update the in-memory `last_activity_at` value but do not add records.

Active spill files remain under `temp`. After the final record is written and the file handle is closed, the file is atomically renamed into `sessions`. Directory membership is therefore the publication contract: every file under `sessions` is complete and immutable.

Publication uses successful direct writes followed by file-handle close. It does not call `fsync` or promise recovery from sudden power loss.

Only one ingress process can own a storage root. A second process fails startup while the operating-system lock is held.

## Orphan cleanup

Unexpected process exit can leave files in `temp`. Cleanup is a separate one-shot command and defaults to the agreed ten-minute grace period. It skips files locked by live session owners:

```bash
cargo run -- cleanup --data-dir ./data
```

## Browser tracker

```html
<script
  defer
  src="/assets/tinyanalytics-v0.autotrack.js"
  data-endpoint="https://analytics.example.com"
  data-include-referrer="true"
  data-write-token="YOUR_WRITE_TOKEN"
></script>
```

The tracker sends a heartbeat every 20 seconds while the page is visible. A session expires after 60 seconds without accepted activity.

## Docker

```bash
./build.sh
ANALYTICS_JWT_SECRET=replace-with-a-long-random-secret ./run.sh
```

The container stores data under `/app/data`.
