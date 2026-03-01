# Tiny Analytics Service Design (High Level)

## 1) Product Scope

Tiny, low-cost analytics for small websites.

- Single-site service per instance.
- Not enterprise scale.
- Optimized for low memory and low CPU.
- Intended to run alongside other containers on a 2GB VM (`t3.small`).

## 2) Core Constraints

- Memory is the primary constraint.
- All major memory should be preallocated at startup.
- Max active sessions is configurable (examples: `100` sessions with ~`32MB` target, `1000` sessions with ~`128MB` target).
- If at max sessions and no expired slots are available, new sessions are dropped.
- Expired sessions are reset in place and slot memory is reused.

## 3) Privacy Requirements

- No cookies.
- No IP tracking.
- Anonymous analytics only.
- Client identity can use a random ID in `localStorage`.

## 4) Data to Track

- Referrer
- UTM fields
- Page views
- Page duration
- Funnels
- Unique visitors (approximate)
- Total visits (sessions)
- Total page views
- Views per visit
- Bounce rate (`single_page_sessions / total_sessions`)
- Browser
- Operating system
- Device type

## 5) Session Model (Confirmed Draft)

Session identifiers:

- `session_id: u64`
- New sessions created by `POST /sessions` and service returns a `u64` session ID.

Session lifecycle:

- Keep-alive interval target: `5s`
- Session TTL: `12s`
- Keep-alive extends expiry (`TTL + keep-alive` behavior)
- Heartbeat grace is implicitly provided by `TTL > heartbeat interval` (`12s` vs `5s`)
- If expired, slot is reset and returned to free capacity

Field sizing direction:

- `page_view_count: u8`
- `page_duration_seconds: u16` tracked for both per-page and per-session aggregates
  - Max `65535s` (~18.2h)
- Funnel path in session: max `8` steps, each step key is `u64 hash + u16 len` (`10 bytes`), total `80 bytes` raw

### Offsite Redirect Continuation (Payment Flow)

Problem:

- A strict `12s` TTL will expire sessions during external checkout/payment redirects.
- Browsers do not guarantee pre-redirect requests/beacons will complete.

Recommended approach (memory-safe):

1. On `POST /sessions`, server returns both:
   - `session_id`
   - signed `resume_token` (contains `session_id`, expiry, signature)
2. Client includes `resume_token` in payment `return_url` parameters.
3. Server keeps a compact continuation record in SQLite (not full event journal), including:
   - `session_id`
   - `client_id_hash`
   - `continue_until_millis` (e.g. now + 30m)
   - minimal counters needed to resume visit math
4. On return, client sends `resume_offsite` with `resume_token`.
5. If token valid and not expired:
   - allocate a new active slot (if needed)
   - restore continuation state
   - continue same logical visit/session ID.
6. If token is missing, fallback to best-effort merge using:
   - same `client_id_hash`
   - short time window (e.g. 30m)
   - known payment referrer/domain hint

Why this fits constraints:

- Active session memory remains bounded (`1000` live slots only).
- No need to keep dormant checkout sessions in RAM.
- Works with no cookies (uses localStorage client ID + signed token).

Fallback behavior:

- If continuation record expired or capacity is full on return, start a new session and mark source as `resume_missed`.

## 6) Hashing and Dictionary Strategy (Confirmed Draft)

In-memory string representation:

- `hash + length` pair
- `hash: u64` (8 bytes)
- `length: u16` (2 bytes)

Rationale:

- Very compact in-memory footprint
- Better collision filtering than hash-only

Persistent lookup:

- SQLite dictionary tables map compact keys to canonical string values.
- No raw event journal in v1.
- Dimension values (browser/OS/device/referrer/UTM/path) are stored as compact keys and dictionary-mapped labels.

## 7) Client Dimensions (Privacy-Safe)

Capture as low-cardinality dimensions:

- Browser family (e.g. Chrome, Safari, Firefox, Edge, Other)
- OS family (e.g. iOS, Android, Windows, macOS, Linux, Other)
- Device type (desktop, mobile, tablet, bot, other)

Privacy constraints:

- Do not store raw IP.
- Do not store raw user-agent string.
- Prefer normalized enum + compact key over raw identifiers.
- Apply minimum-count suppression in reporting for very small buckets if needed.

## 8) Funnels (Confirmed Draft)

- Funnels are discovered dynamically.
- Per-session funnel length capped at `8`.
- Funnel step key size is `10` bytes (`u64 hash + u16 len`).
- Global aggregation uses a bounded funnel trie.
- Trie has a configured maximum node count.
- If a path cannot be inserted due to capacity, group under an `other` bucket.
- When trie saturation is sustained, periodically reset trie to reclaim structure and keep memory bounded.

## 9) Ingest and Wire Format

Decision:

- Do not use JSON payloads for ingest.
- Use binary transfer encoding with hardcoded Avro-like schema (not dynamic schema negotiation).

API direction:

- Session creation endpoint:
  - `POST /sessions` -> returns `session_id: u64`
- Event ingest endpoint(s):
  - binary body, fixed schema, versioned route

Note:

- This intentionally deviates from JSON-RPC-style action payloads in the broader style guide to reduce payload size and parsing overhead for this specific service.

## 10) Storage and Reporting

- SQLite stores dictionaries and rolled-up aggregates.
- No event journal initially.
- Reporting latency target: minutes (not real-time seconds).
- Query speed is not a primary optimization goal.
- Visit is treated as session for KPI calculations.

Retention direction:

- Use periodic bucket compaction and retention windows to bound disk growth.
- Initial bucket plan:
  - `1h` buckets retained for last `4d`
  - `1d` buckets retained for last `90d`
  - `1w` buckets retained for last `2y`
  - Delete data older than `2y`

## 11) Unique Visitor Strategy and Rollups

Constraint:

- We cannot store all client IDs in memory or per-bucket arrays.

Approach:

- Track unique visitors with a fixed-size HyperLogLog (HLL) sketch per bucket stream.
- Input key is anonymized `client_id_hash` derived from localStorage ID.
- HLL is mergeable, so rollups are safe and bounded-memory.

Why this works for rollups:

- Do not sum hourly unique counts directly.
- Instead, merge hourly HLL sketches into daily, and daily into weekly.
- Query-time unique visitors are estimated from the merged sketch.

Default sizing:

- Start with `p=10` (`m=1024` registers).
- Relative error is about `1.04/sqrt(m)` (~3.25%).
- Memory stays fixed per sketch, independent of traffic volume.

KPI formulas per bucket:

- `total_visits = session_count`
- `total_page_views = sum(page_views)`
- `views_per_visit = total_page_views / total_visits`
- `bounce_rate = single_page_sessions / total_visits`
- `unique_visitors = estimate(hll_sketch)`

## 12) Duration Sampling and Rollups

Goal:

- Keep duration analytics fair and bounded-memory while still providing average and variability.

Approach per open 1-hour bucket:

- Maintain a fixed-size reservoir of duration samples (`N` slots).
- Use reservoir sampling (Algorithm R), not first-in-wins.
  - First-in-wins is time-biased toward early traffic in the hour.
  - Reservoir sampling gives each event equal probability of being retained.
- Track running moments with Welford updates for:
  - `count`
  - `mean`
  - `m2` (for variance/stddev)

At bucket close:

- Persist:
  - `sample_count`
  - `mean_duration_seconds`
  - `stddev_duration_seconds`
  - optional `p50/p90` estimated from the reservoir sample
- Downstream `1d` and `1w` rollups are merged from hourly/daily aggregates with weighted stats.

Memory control:

- `N` is fixed in config.
- Default value: `N=256` per active 1h bucket stream.
- Total memory is deterministic: `N * sample_slot_size * active_streams`.

## 13) SLO Priority

Primary SLO:

- Low CPU usage.

Secondary:

- Keep memory within strict configured caps.

## 14) Initial Memory Budgeting Approach

Define explicit caps by subsystem and enforce via config:

- Session slab (`max_sessions * session_slot_size`)
- Active session index map (fixed capacity)
- Funnel trie node pool (fixed capacity)
- Ingest buffer/ring sizes (fixed capacity)
- SQLite page cache (bounded)

Two starter presets:

- `tiny`: target ~32MB, `max_sessions=100`
- `small`: target ~128MB, `max_sessions=1000`

## 15) Locked v1 Decisions

- `max_sessions=1000`
- Keep-alive every `5s`
- Session TTL `12s`
- Heartbeat grace is implicit via `TTL(12s) > heartbeat(5s)`
- Peak ingest design target: `600 events/sec`
- Session IDs are random CSPRNG `u64`
- `page_view_count` in session is capped `u8` (`0..255`)
- Aggregate page counters use `u16`
- Duration is tracked for both per-page and per-session aggregates (`u16` seconds)
- KPIs include unique visitors, total visits, total page views, views per visit, and bounce rate
- Unique visitors are estimated with mergeable fixed-size HLL sketches (no per-ID arrays)
- Track dimensions: browser, OS, and device type
- Ingest uses custom binary payloads
- Reporting APIs return JSON
- Hourly duration stats use fixed-size reservoir sampling + mean/stddev rollup
- Hourly duration reservoir size default is `N=256`
- Retention starts with:
  - `1h` buckets for `4d`
  - `1d` buckets for `90d`
  - `1w` buckets for `2y`
  - delete after `2y`

## 16) Next Step

Next, produce a concrete v1 technical spec with:

- Exact `SessionSlot` byte layout and per-session memory math
- Exact endpoint contract and binary schemas
- Trie node struct and max-node sizing math
- Compaction/retention table definitions for SQLite
