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

Auth env vars:

- `ANALYTICS_JWT_SECRET` signs/verifies access tokens
- create/check tokens via `cargo run -- tui`

## Docker

```bash
cd services/tinyanalytics
docker build -t tinyanalytics:v0 .
docker run --rm -p 8080:8080 -v "$(pwd)/data:/app/data" tinyanalytics:v0
```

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
