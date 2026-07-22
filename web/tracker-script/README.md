# Browser Script (V0)

The tracker is designed primarily for single-page applications. One document owns one active TinyAnalytics session. Client-side route changes add page-view events to that session; they do not create a new session.

## Install (Single Script)

Copy `web/tracker-script/tinyanalytics-v0.autotrack.js` to your website assets and include it:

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

- Script records the initial page view inside session creation and tracks later page views on:
  - `history.pushState`
  - `history.replaceState`
  - browser `popstate`
  - hash route changes
- History API navigation stays in the current session. Full document navigation, lifecycle hiding, timeout, or shutdown ends it.
- Script immediately creates and stores a random 128-bit client ID in the website origin's local storage if one does not exist.
- Script generates a random 128-bit session ID and sends a complete timestamped branch-1 create event containing the initial path, referrer, raw user agent, primary language, IANA timezone, and screen dimensions to `POST /sessions`.
- Script sends binary payloads to `POST /sessions/{session_id}/events`.
- Page views use `fetch` with `keepalive` enabled.
- While the page is visible, the script sends an empty-body beacon to `POST /sessions/{session_id}/ping` every 20s.
- When the document becomes hidden or receives `pagehide`, the script sends a complete branch-2 terminal event by Beacon to `POST /sessions/{session_id}/events`, with keepalive fetch as fallback. Returning to visibility starts a new session.
- Event bodies are capped at 1024 encoded bytes. Oversized events are dropped by the script and rejected by the service.
- Event bodies use Avro-style zig-zag variable-length integers and long-prefixed UTF-8 strings, without an embedded schema. A later page view is timestamp, union branch `3`, then path.
- `data-endpoint` is the TinyAnalytics base URL, such as `https://analytics.example.com`.
- If `data-endpoint` is missing, same-origin is used.
- `data-include-referrer="false"` omits the initial session referrer.
- `data-write-token` is required when backend auth is enabled.
- A `404` response marks the session inactive and allows recreation. A `503` is transient ingress incapacity and is distinct from external `429` rate limiting.
