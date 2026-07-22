# TinyAnalytics

TinyAnalytics is a small, self-hosted analytics ingress for websites that do not want to send telemetry to a cloud analytics provider.

The ingress is intentionally write-only. It stores each completed session as one immutable binary object block and publishes it by moving it from a temporary directory into a date-partitioned session directory. A separate process can periodically compile reporting projections.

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
- `POST /sessions/{session_id}/events`: append a page view or client terminal event
- `POST /sessions/{session_id}/ping`: renew a session without appending an event

The former summary routes are no longer served by ingress. Reporting belongs in a separate projection process.

## Configuration

- `ANALYTICS_JWT_SECRET`: required token signing secret
- `ANALYTICS_HOST`: bind host, default `0.0.0.0`
- `ANALYTICS_PORT`: bind port, default `9000`
- `ANALYTICS_DATA_DIR`: storage root, default `./data`
Ingress tuning is owned by startup code: 32 persistent workers, 256 KiB per reusable buffer, eight commands per worker, a 60-second TTL, two minutes of client clock skew, and 1 KiB event bodies. Operational host, port, data path, and JWT secret remain environment settings. Browser pings remain fixed at 20 seconds.

Binary event bodies use Avro-style primitive encodings without an embedded or published schema: zig-zag variable-length `int` and `long` values, and UTF-8 strings prefixed by a `long` byte length. Union branches are `1` session created, `2` session ended, and `3` page view. The private development schema is [`docs/events.avsc`](docs/events.avsc).

## Storage

Session files use the session's UTC start date:

```text
data/
  temp/{session_id}.events
  temp/{session_id}.block
  sessions/YYYY/MM/DD/T{HHMMSS}-{session_id}.avro
```

The partition and filename time use the session's UTC start time. The `.avro` suffix denotes Avro-style binary primitives; these files are not Avro Object Container Files and contain no embedded schema.

Each completed file contains `long object_count`, `long payload_size`, the exact client-authored session-created body, accepted page views, and exactly one terminal object. Explicit terminals are client-authored; timeout and shutdown terminals are server-authored. At close, ingress writes the header and payload to a temporary block, closes it, and atomically renames it into `sessions`.

Publication uses successful direct writes followed by file-handle close. It does not call `fsync` or promise recovery from sudden power loss.

Only one ingress process can own a storage root. A second process fails startup while the operating-system lock is held.

At startup, after acquiring the storage-root lock, ingress removes every orphan under `temp` and recreates the directory. Temporary sessions are never recovered.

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

The tracker is SPA-first. It stores a durable random client ID and generates one fresh session ID per document session. History API and hash route changes append page views without replacing that session. It sends the complete create event, page views with keepalive fetch, empty 20-second visible-page pings, and terminal events to the event endpoint using Beacon with a fetch fallback. `404` means inactive and `503` means transient ingress capacity.

## Docker

```bash
./build.sh
ANALYTICS_JWT_SECRET=replace-with-a-long-random-secret ./run.sh
```

The container stores data under `/app/data`.
