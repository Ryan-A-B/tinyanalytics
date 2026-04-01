# tinyanalytics monorepo

## Structure

- `services/tinyanalytics`: Rust backend service (V0)
- `web/tracker-script`: drop-in browser tracking script
- `docs`: design and spec documents

## Run service (local)

```bash
source "$HOME/.cargo/env"
cd services/tinyanalytics
cargo run -- serve
```

## CLI modes

```bash
# Run API server
cargo run -- serve

# Open interactive token TUI
cargo run -- tui
```

Service endpoints:

- `POST /v0/sessions` create session
- `POST /v0/events` binary ingest for all event types (single route)
- `GET /v0/summary?bucket=1h&index=0` summary JSON
- `GET /v0/summary/range?bucket=1h&start_index=-23&end_index=0` summary range JSON

Auth env vars:

- `ANALYTICS_JWT_SECRET` is required and signs/verifies access tokens
- create/check tokens via `cargo run -- tui`

## Docker (single container)

```bash
./build.sh
./run.sh
```

`./build.sh` defaults to `tinyanalytics:v0`.

`./run.sh` defaults to `tinyanalytics:v0` on port `9000` and mounts:

- `./services/tinyanalytics/data:/app/data`

## Dev stack (backend + example site)

```bash
# optionally copy and edit .env to overrride for dev
cp .env.example .env
./dev.sh
```

This starts:

- backend API on `http://localhost:9000`
- example static site on `http://localhost:9201/example-test/index.html`

The dev Compose backend uses the container's internal `/app/data` and does not bind-mount the host `data` directory.

## Summary range API

Examples:

```bash
# Last 24 hourly buckets
GET /v0/summary/range?bucket=1h&preset=last_24h&access_token=...

# Buckets since UTC midnight today
GET /v0/summary/range?bucket=1h&preset=today&access_token=...

# Explicit range
GET /v0/summary/range?bucket=1h&start_index=-23&end_index=0&access_token=...
```

Rules:

- `bucket` must be `1h`
- indices are relative to current hour bucket (`0` is current, `-1` is previous)
- `start_index <= end_index <= 0`

## Browser install

Use `web/tracker-script/tinyanalytics-v0.autotrack.js` from your site:

```html
<script
  defer
  src="/assets/tinyanalytics-v0.autotrack.js"
  data-endpoint="https://analytics.example.com"
  data-include-referrer="true"
></script>
```

## Frontend test page

Use `web/example-test/index.html` as a manual integration harness.

It:

- is now a small multi-page site (`index`, `pricing`, `docs`, `about`)
- auto-tracks page views on every page load/navigation
- auto-refreshes `GET /v0/summary?bucket=1h&index=0` and displays JSON output
- expects tokens in page placeholders (`REPLACE_WITH_READ_TOKEN`, `REPLACE_WITH_WRITE_TOKEN`)
