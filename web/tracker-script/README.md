# Browser Script (V0)

## Install (Single Script)

Copy `browser/tinyanalytics-v0.autotrack.js` to your website assets and include it:

```html
<script
  defer
  src="/assets/tinyanalytics-v0.autotrack.js"
  data-endpoint="https://analytics.example.com"
  data-include-referrer="true"
  data-write-token="YOUR_WRITE_TOKEN"
></script>
```

## Notes

- Script auto-tracks page views on:
  - initial page load
  - `history.pushState`
  - `history.replaceState`
  - browser `popstate`
  - hash route changes
- Script sends binary payloads to `POST /v0/events` (single event route).
- Script creates a session via `POST /v0/sessions` on init.
- While the page is visible, the script sends keepalive heartbeats through `POST /v0/events` every 20s.
- Event bodies are capped at 1 KiB. Oversized page-view events are dropped by the script and rejected by the service.
- `data-endpoint` can be base URL (`https://analytics.example.com`) or full event endpoint.
- If `data-endpoint` is missing, same-origin is used.
- `data-include-referrer=\"false\"` disables referrer tracking.
- `data-write-token` is required when backend auth is enabled.
