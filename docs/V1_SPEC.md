# Tiny Analytics v1 Technical Spec

## 1) Scope

This spec converts the decisions in `DESIGN.md` into implementable v1 details:

- bounded memory, preallocated runtime
- 50 max active sessions (default target)
- binary ingest, JSON query
- privacy-safe anonymous tracking

## 2) Runtime Configuration

```text
max_sessions = 50
heartbeat_interval_seconds = 5
session_ttl_seconds = 12
offsite_continue_window_seconds = 1800   # 30 min

duration_reservoir_size = 256
hll_precision = 10                        # m=1024

funnel_max_steps = 8
funnel_step_key_bytes = 10                # u64 hash + u16 len
funnel_trie_max_nodes = <set per memory target>

retention_hours_bucket_days = 4
retention_days_bucket_days = 90
retention_weeks_bucket_years = 2
```

## 3) Core In-Memory Layout

## 3.1 Primitive Keys

- `HashLenKey`:
  - `hash: u64`
  - `len: u16`
  - packed size target: `10` bytes

## 3.2 SessionSlot

```text
SessionSlot {
  in_use: u8
  session_id: u64
  client_id_hash: u64

  created_at_millis: u64
  last_seen_millis: u64
  expires_at_millis: u64

  page_view_count: u8                  # cap 255
  page_duration_seconds_total: u16

  referrer: HashLenKey                 # 10
  utm_source: HashLenKey               # 10
  utm_medium: HashLenKey               # 10
  utm_campaign: HashLenKey             # 10
  utm_term: HashLenKey                 # 10
  utm_content: HashLenKey              # 10

  browser_family: u8                   # enum
  os_family: u8                        # enum
  device_type: u8                      # enum

  funnel_len: u8                       # 0..8
  funnel_steps: [HashLenKey; 8]        # 80 bytes total
}
```

Notes:

- Keep struct padded/aligned intentionally; avoid implicit heap allocations.
- Any string-like values are represented as `HashLenKey`.
- Session arrays are preallocated at startup: `Vec<SessionSlot>::with_capacity(max_sessions)` then fully initialized.

## 3.3 Indexes and Pools

- Active session index:
  - fixed-capacity hash map `session_id -> slot_index`
  - capacity sized for `max_sessions` with headroom (e.g. load factor <= 0.8)
- Free slot stack:
  - fixed `Vec<u16>`/`Vec<u32>` of available indices
- Expiration wheel:
  - ring of buckets for TTL sweeps (1-second ticks)
- Funnel trie node pool:
  - preallocated node array of `funnel_trie_max_nodes`
  - no dynamic growth after startup

## 4) Wire Protocol

## 4.1 General

- Ingest: custom binary v1 messages.
- Read/reporting: JSON over REST.
- All times in millis since Unix epoch UTC.

## 4.2 Session Create

`POST /sessions`

Request body (binary):

```text
CreateSessionV1 {
  client_id_hash: u64
  user_agent_len: u16
  user_agent_utf8_bytes: [u8; user_agent_len]
  referrer_len: u16
  referrer_utf8_bytes: [u8; referrer_len]
  utm_source_len: u16
  utm_source_utf8_bytes: [u8; utm_source_len]
  utm_medium_len: u16
  utm_medium_utf8_bytes: [u8; utm_medium_len]
  utm_campaign_len: u16
  utm_campaign_utf8_bytes: [u8; utm_campaign_len]
  utm_term_len: u16
  utm_term_utf8_bytes: [u8; utm_term_len]
  utm_content_len: u16
  utm_content_utf8_bytes: [u8; utm_content_len]
}
```

Server hashing rule:

- Client sends full string values.
- Server computes internal `HashLenKey` (`u64 hash + u16 len`) for storage and aggregation.

Response body (binary):

```text
CreateSessionResponseV1 {
  session_id: u64
  resume_token_len: u16
  resume_token_bytes: [u8; resume_token_len]
  expires_at_millis: u64
}
```

## 4.3 Event Ingest

`POST /events`

Request envelope:

```text
EventEnvelopeV1 {
  session_id: u64
  event_type: u8
  event_time_millis: u64
  payload_len: u16
  payload_bytes: [u8; payload_len]
}
```

Event types:

- `1 = keepalive`
- `2 = page_view`
- `3 = heartbeat_duration`
- `4 = funnel_step`
- `5 = resume_offsite`

Payload examples:

- `keepalive`: empty payload
- `page_view`:
  - `path_len:u16 + path_utf8_bytes`
- `heartbeat_duration`:
  - `delta_seconds:u16`
  - optional `page_len:u16 + page_utf8_bytes`
- `funnel_step`:
  - `step_len:u16 + step_utf8_bytes`
- `resume_offsite`:
  - `token_len:u16 + token_bytes`

## 4.4 Query APIs (JSON)

Query selector format:

- `bucket`: one of `1h`, `1d`, `1w`
- `index`: relative bucket index
  - `0` = current open bucket
  - `-1` = previous closed bucket
  - `-2` = two buckets ago

Examples:

- `GET /analytics/v1/summary?bucket=1h&index=-1`
- `GET /analytics/v1/funnels?bucket=1d&index=-1`
- `GET /analytics/v1/dimensions/browsers?bucket=1h&index=0`
- `GET /analytics/v1/dimensions/os?bucket=1h&index=0`
- `GET /analytics/v1/dimensions/devices?bucket=1h&index=0`

## 5) Offsite Continuation

Token issuance:

- `POST /sessions` returns `resume_token`.

Return flow:

- Client includes token in payment return URL.
- Client sends `resume_offsite` event with token.
- Server validates signature and expiry.

Continuation storage (SQLite):

- Compact row keyed by `session_id`, with:
  - `client_id_hash`
  - `continue_until_millis`
  - minimal accumulators needed to continue the same logical visit

Fallback:

- If token missing/invalid/expired or no capacity, create new session and tag resume state `resume_missed`.

## 6) Aggregation Rules

Visit/session:

- `visit == session`
- `total_visits = session_count`

Page metrics:

- `total_page_views = sum(page_views)`
- `views_per_visit = total_page_views / total_visits`
- `bounce_rate = single_page_sessions / total_visits`

Duration:

- track per-page and per-session totals (`u16` seconds at ingest/storage points that need bounded representation)
- hourly duration stats use:
  - reservoir sampling (N=256, Algorithm R)
  - Welford (`count`, `mean`, `m2`)
- hourly close persists mean/stddev (+ optional sampled percentiles)

Unique visitors:

- HLL (`p=10`) per bucket stream
- rollups merge sketches; never sum estimates

## 7) Funnel Trie Rules

- Max 8 steps per session.
- Step key = `u64 hash + u16 len`.
- Trie node pool has fixed max.
- If insertion cannot allocate node, route transition to `other`.
- When saturation persists past threshold, rotate/reset trie on window boundary.

## 8) SQLite Schema (Initial)

## 8.1 Dictionary

```sql
CREATE TABLE IF NOT EXISTS dictionary_values (
  key_hash INTEGER NOT NULL,
  key_len INTEGER NOT NULL,
  value_text TEXT NOT NULL,
  first_seen_millis INTEGER NOT NULL,
  PRIMARY KEY (key_hash, key_len)
);
```

## 8.2 Hourly Metrics

```sql
CREATE TABLE IF NOT EXISTS metrics_hourly (
  bucket_start_millis INTEGER NOT NULL,
  visits INTEGER NOT NULL,
  single_page_sessions INTEGER NOT NULL,
  total_page_views INTEGER NOT NULL,
  duration_count INTEGER NOT NULL,
  duration_mean REAL NOT NULL,
  duration_m2 REAL NOT NULL,
  unique_hll BLOB NOT NULL,
  PRIMARY KEY (bucket_start_millis)
);
```

## 8.3 Daily Metrics

```sql
CREATE TABLE IF NOT EXISTS metrics_daily (
  bucket_start_millis INTEGER NOT NULL,
  visits INTEGER NOT NULL,
  single_page_sessions INTEGER NOT NULL,
  total_page_views INTEGER NOT NULL,
  duration_count INTEGER NOT NULL,
  duration_mean REAL NOT NULL,
  duration_m2 REAL NOT NULL,
  unique_hll BLOB NOT NULL,
  PRIMARY KEY (bucket_start_millis)
);
```

## 8.4 Weekly Metrics

```sql
CREATE TABLE IF NOT EXISTS metrics_weekly (
  bucket_start_millis INTEGER NOT NULL,
  visits INTEGER NOT NULL,
  single_page_sessions INTEGER NOT NULL,
  total_page_views INTEGER NOT NULL,
  duration_count INTEGER NOT NULL,
  duration_mean REAL NOT NULL,
  duration_m2 REAL NOT NULL,
  unique_hll BLOB NOT NULL,
  PRIMARY KEY (bucket_start_millis)
);
```

## 8.5 Dimension Breakdowns

```sql
CREATE TABLE IF NOT EXISTS metrics_hourly_dimensions (
  bucket_start_millis INTEGER NOT NULL,
  browser_family INTEGER NOT NULL,
  os_family INTEGER NOT NULL,
  device_type INTEGER NOT NULL,
  visits INTEGER NOT NULL,
  single_page_sessions INTEGER NOT NULL,
  total_page_views INTEGER NOT NULL,
  unique_hll BLOB NOT NULL,
  PRIMARY KEY (bucket_start_millis, browser_family, os_family, device_type)
);
```

## 8.6 Offsite Continuations

```sql
CREATE TABLE IF NOT EXISTS session_continuations (
  session_id INTEGER PRIMARY KEY,
  client_id_hash INTEGER NOT NULL,
  continue_until_millis INTEGER NOT NULL,
  state_blob BLOB NOT NULL
);
```

## 9) Retention and Compaction Jobs

- hourly compaction:
  - keep `metrics_hourly` for 4 days
  - compact older hours into daily
- daily compaction:
  - keep `metrics_daily` for 90 days
  - compact older days into weekly
- weekly compaction:
  - keep `metrics_weekly` for 2 years
  - delete older

## 10) Capacity/Failure Behavior

- If `max_sessions` reached and no expired slot available:
  - reject new session creation (drop 1001st behavior)
- Existing active sessions continue until expiry.
- For ingestion to unknown/expired session:
  - return explicit status code and let client create new session.

## 11) Open Implementation Choices

1. Binary framing details:
   - fixed little-endian packed structs vs varint framing
2. Signature scheme for `resume_token`:
   - HMAC-SHA256 with rotating key ID recommended
3. Funnel saturation reset trigger:
   - fixed utilization threshold (e.g. 95% for 3 consecutive intervals)
