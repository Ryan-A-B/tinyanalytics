# Tiny Analytics V0 Spec (True MVP)

## 1) Goal

Ship the smallest usable analytics service:

- Track page views only.
- Keep memory bounded and low.
- Use binary ingest and JSON query.
- No cookies, no IP storage, anonymous only.

## 2) Out of Scope for V0

- Sessions/visits
- Unique visitors
- Bounce rate
- Duration tracking
- Funnels
- Browser/OS/device dimensions
- Offsite continuation

## 3) Data Model

Single event type: `page_view`.

Per event fields (binary ingest payload):

- `event_time_millis: u64`
- `path_len: u16`
- `path_utf8_bytes: [u8; path_len]`
- `referrer_len: u16` (`0` if absent)
- `referrer_utf8_bytes: [u8; referrer_len]`

Hashing happens on the server:

- server computes internal `HashLenKey` (`u64 hash + u16 len`) for storage and aggregation
- client sends full string values

## 4) API

## 4.1 Ingest (Binary)

`POST /v0/events/page_view`

Binary payload:

```text
PageViewEventV0 {
  event_time_millis: u64
  path_len: u16
  path_utf8_bytes: [u8; path_len]
  referrer_len: u16
  referrer_utf8_bytes: [u8; referrer_len]
}
```

Response:

- `202 Accepted` on success
- `400` on malformed payload
- `429` when ingest queue is full

## 4.2 Query (JSON)

Query selector format:

- `bucket`: bucket size (`1h` for V0)
- `index`: relative bucket index
  - `0` = current open bucket
  - `-1` = previous closed bucket
  - `-2` = two buckets ago

Examples:

- current hour: `bucket=1h&index=0`
- last hour: `bucket=1h&index=-1`

`GET /v0/summary?bucket=1h&index=-1`

Response:

```json
{
  "total_page_views": 12345,
  "pages": {
    "/": 4000,
    "/pricing": 2500,
    "/docs": 1200
  }
}
```

## 5) Aggregation and Storage

- Aggregate into 1-hour buckets only for V0.
- Keep in-memory current-hour counters in fixed-capacity maps.
- Flush to SQLite periodically (for example every 5s) and on shutdown.

SQLite tables:

```sql
CREATE TABLE IF NOT EXISTS dictionary_values (
  key_hash INTEGER NOT NULL,
  key_len INTEGER NOT NULL,
  value_text TEXT NOT NULL,
  first_seen_millis INTEGER NOT NULL,
  PRIMARY KEY (key_hash, key_len)
);

CREATE TABLE IF NOT EXISTS pageviews_hourly (
  bucket_start_millis INTEGER NOT NULL,
  path_hash INTEGER NOT NULL,
  path_len INTEGER NOT NULL,
  page_views INTEGER NOT NULL,
  PRIMARY KEY (bucket_start_millis, path_hash, path_len)
);

CREATE TABLE IF NOT EXISTS totals_hourly (
  bucket_start_millis INTEGER PRIMARY KEY,
  total_page_views INTEGER NOT NULL
);
```

Implementation note:

- `summary` includes both total and per-page counts.
- `pageviews_hourly` and `totals_hourly` are both required in V0.

## 6) Retention

- No retention policy in V0.
- Data cleanup/compaction is deferred to V1.

## 7) Runtime Defaults

```text
max_ingest_queue = 4096
sqlite_flush_interval_seconds = 5
```

## 8) Success Criteria

- Ingest and query work end-to-end for page views.
- Memory remains bounded under steady load.
- Service can run with a small RAM budget (for example 32MB target envelope).

## 9) V1 Upgrade Path

After V0 is stable, add in order:

1. Sessions/visits
2. Unique visitors (HLL)
3. Duration stats
4. Funnels
5. Dimension breakdowns (browser/OS/device)
