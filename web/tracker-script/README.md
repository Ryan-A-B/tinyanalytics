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
- Script creates a session via `POST /sessions` on init.
- Script sends binary payloads to `POST /sessions/{session_id}/events`.
- While the page is visible, the script sends an empty-body keepalive to `POST /sessions/{session_id}/ping` every 20s.
- Event bodies are capped at 1 KiB. Oversized page-view events are dropped by the script and rejected by the service.
- Event bodies use Avro-style zig-zag variable-length integers and long-prefixed UTF-8 strings, without an embedded schema. A page view is timestamp, union branch `0`, path, then referrer.
- `data-endpoint` is the TinyAnalytics base URL, such as `https://analytics.example.com`.
- If `data-endpoint` is missing, same-origin is used.
- `data-include-referrer=\"false\"` disables referrer tracking.
- `data-write-token` is required when backend auth is enabled.
