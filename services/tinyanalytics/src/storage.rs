use std::collections::BTreeMap;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crc::{Crc, CRC_64_ECMA_182};
use rusqlite::{params, Connection};

use crate::models::{CurrentBucketState, HashLenKey, Summary};

const CRC64: Crc<u64> = Crc::<u64>::new(&CRC_64_ECMA_182);
pub(crate) const ONE_HOUR_MILLIS: i64 = 60 * 60 * 1000;

pub(crate) fn summary_for_current_bucket(
    connection: &mut Connection,
    current_bucket_state: &CurrentBucketState,
) -> Result<Summary, String> {
    let mut pages = BTreeMap::new();

    for (key, page_views) in &current_bucket_state.pages {
        let path = get_dictionary_value(connection, *key)?
            .unwrap_or_else(|| format!("unknown:{}:{}", key.hash, key.len));
        pages.insert(path, *page_views);
    }

    let mut sessions_by_entry_page = BTreeMap::new();
    for (key, sessions) in &current_bucket_state.sessions_by_entry_page {
        let path = get_dictionary_value(connection, *key)?
            .unwrap_or_else(|| format!("unknown:{}:{}", key.hash, key.len));
        sessions_by_entry_page.insert(path, *sessions);
    }

    let mut sessions_by_referrer = BTreeMap::new();
    for (key, sessions) in &current_bucket_state.sessions_by_referrer {
        let referrer = get_dictionary_value(connection, *key)?
            .unwrap_or_else(|| format!("unknown:{}:{}", key.hash, key.len));
        sessions_by_referrer.insert(referrer, *sessions);
    }
    if current_bucket_state.direct_sessions > 0 {
        sessions_by_referrer.insert("(direct)".to_string(), current_bucket_state.direct_sessions);
    }

    let avg_visit_duration_seconds = if current_bucket_state.completed_visits == 0 {
        0.0
    } else {
        current_bucket_state.total_visit_duration_seconds as f64 / current_bucket_state.completed_visits as f64
    };
    let bounce_rate = if current_bucket_state.total_visits == 0 {
        0.0
    } else {
        current_bucket_state.bounce_visits as f64 / current_bucket_state.total_visits as f64
    };

    Ok(Summary {
        total_page_views: current_bucket_state.total_page_views,
        pages,
        total_visits: current_bucket_state.total_visits,
        avg_visit_duration_seconds,
        bounce_rate,
        sessions_by_referrer,
        sessions_by_entry_page,
    })
}

pub(crate) fn load_current_bucket_state(
    connection: &mut Connection,
    bucket_start_millis: i64,
) -> Result<CurrentBucketState, String> {
    let total_page_views = get_total_for_bucket(connection, bucket_start_millis)?;
    let mut page_counts = std::collections::HashMap::new();

    let mut statement = connection
        .prepare(
            "SELECT path_hash, path_len, page_views
             FROM pageviews_hourly
             WHERE bucket_start_millis = ?1",
        )
        .map_err(|error| format!("failed preparing current bucket load query: {error}"))?;

    let mut rows = statement
        .query(params![bucket_start_millis])
        .map_err(|error| format!("failed querying current bucket rows: {error}"))?;

    while let Some(row) = rows
        .next()
        .map_err(|error| format!("failed reading current bucket row: {error}"))?
    {
        let path_hash: i64 = row
            .get(0)
            .map_err(|error| format!("failed reading current bucket path hash: {error}"))?;
        let path_len: i64 = row
            .get(1)
            .map_err(|error| format!("failed reading current bucket path length: {error}"))?;
        let page_views: i64 = row
            .get(2)
            .map_err(|error| format!("failed reading current bucket page views: {error}"))?;

        if path_len < 0 {
            return Err("failed loading current bucket: negative path length".to_string());
        }

        page_counts.insert(
            HashLenKey {
                hash: path_hash as u64,
                len: path_len as u16,
            },
            page_views.max(0) as u64,
        );
    }

    Ok(CurrentBucketState {
        bucket_start_millis,
        total_page_views,
        pages: page_counts,
        total_visits: 0,
        completed_visits: 0,
        total_visit_duration_seconds: 0,
        bounce_visits: 0,
        direct_sessions: 0,
        sessions_by_referrer: std::collections::HashMap::new(),
        sessions_by_entry_page: std::collections::HashMap::new(),
    })
}

pub(crate) fn summary_for_historical_bucket(
    connection: &mut Connection,
    bucket_start_millis: i64,
) -> Result<Summary, String> {
    let total_page_views = get_total_for_bucket(connection, bucket_start_millis)?;

    let mut pages = BTreeMap::new();
    let mut statement = connection
        .prepare(
            "SELECT dictionary_values.value_text, pageviews_hourly.page_views
             FROM pageviews_hourly
             INNER JOIN dictionary_values
             ON dictionary_values.key_hash = pageviews_hourly.path_hash
             AND dictionary_values.key_len = pageviews_hourly.path_len
             WHERE pageviews_hourly.bucket_start_millis = ?1",
        )
        .map_err(|error| format!("failed preparing historical summary query: {error}"))?;

    let mut rows = statement
        .query(params![bucket_start_millis])
        .map_err(|error| format!("failed querying historical summary rows: {error}"))?;

    while let Some(row) = rows
        .next()
        .map_err(|error| format!("failed reading historical summary row: {error}"))?
    {
        let path: String = row
            .get(0)
            .map_err(|error| format!("failed reading historical path: {error}"))?;
        let page_views: i64 = row
            .get(1)
            .map_err(|error| format!("failed reading historical page views: {error}"))?;
        pages.insert(path, page_views.max(0) as u64);
    }

    Ok(Summary {
        total_page_views,
        pages,
        total_visits: 0,
        avg_visit_duration_seconds: 0.0,
        bounce_rate: 0.0,
        sessions_by_referrer: BTreeMap::new(),
        sessions_by_entry_page: BTreeMap::new(),
    })
}

pub(crate) fn initialize_schema(connection: &mut Connection) -> Result<(), String> {
    connection
        .execute_batch(
            "
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;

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
            ",
        )
        .map_err(|error| format!("failed executing schema: {error}"))
}

pub(crate) fn upsert_dictionary_value(
    connection: &mut Connection,
    key: HashLenKey,
    value_text: &str,
) -> Result<(), String> {
    connection
        .execute(
            "INSERT OR IGNORE INTO dictionary_values (key_hash, key_len, value_text, first_seen_millis)
             VALUES (?1, ?2, ?3, ?4)",
            params![key.hash as i64, key.len as i64, value_text, now_utc_millis()],
        )
        .map_err(|error| format!("failed upserting dictionary value: {error}"))?;

    Ok(())
}

pub(crate) fn get_dictionary_value(
    connection: &mut Connection,
    key: HashLenKey,
) -> Result<Option<String>, String> {
    let result = connection.query_row(
        "SELECT value_text FROM dictionary_values WHERE key_hash = ?1 AND key_len = ?2",
        params![key.hash as i64, key.len as i64],
        |row| row.get::<_, String>(0),
    );

    match result {
        Ok(value) => Ok(Some(value)),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
        Err(error) => Err(format!("failed querying dictionary value: {error}")),
    }
}

pub(crate) fn increment_bucket_counts(
    connection: &mut Connection,
    bucket_start_millis: i64,
    path_key: HashLenKey,
) -> Result<(), String> {
    let transaction = connection
        .transaction()
        .map_err(|error| format!("failed starting increment transaction: {error}"))?;

    transaction
        .execute(
            "INSERT INTO totals_hourly (bucket_start_millis, total_page_views)
             VALUES (?1, 1)
             ON CONFLICT(bucket_start_millis)
             DO UPDATE SET total_page_views = total_page_views + 1",
            params![bucket_start_millis],
        )
        .map_err(|error| format!("failed incrementing totals_hourly: {error}"))?;

    transaction
        .execute(
            "INSERT INTO pageviews_hourly (bucket_start_millis, path_hash, path_len, page_views)
             VALUES (?1, ?2, ?3, 1)
             ON CONFLICT(bucket_start_millis, path_hash, path_len)
             DO UPDATE SET page_views = page_views + 1",
            params![bucket_start_millis, path_key.hash as i64, path_key.len as i64],
        )
        .map_err(|error| format!("failed incrementing pageviews_hourly: {error}"))?;

    transaction
        .commit()
        .map_err(|error| format!("failed committing increment transaction: {error}"))?;

    Ok(())
}

pub(crate) fn flush_current_bucket(
    connection: &mut Connection,
    current_bucket_state: &CurrentBucketState,
) -> Result<(), String> {
    let transaction = connection
        .transaction()
        .map_err(|error| format!("failed starting flush transaction: {error}"))?;

    transaction
        .execute(
            "INSERT INTO totals_hourly (bucket_start_millis, total_page_views)
             VALUES (?1, ?2)
             ON CONFLICT(bucket_start_millis)
             DO UPDATE SET total_page_views = excluded.total_page_views",
            params![
                current_bucket_state.bucket_start_millis,
                current_bucket_state.total_page_views as i64
            ],
        )
        .map_err(|error| format!("failed upserting totals_hourly: {error}"))?;

    transaction
        .execute(
            "DELETE FROM pageviews_hourly WHERE bucket_start_millis = ?1",
            params![current_bucket_state.bucket_start_millis],
        )
        .map_err(|error| format!("failed clearing pageviews for current bucket: {error}"))?;

    {
        let mut insert_statement = transaction
            .prepare(
                "INSERT INTO pageviews_hourly (bucket_start_millis, path_hash, path_len, page_views)
                 VALUES (?1, ?2, ?3, ?4)",
            )
            .map_err(|error| format!("failed preparing pageviews insert statement: {error}"))?;

        for (path_key, page_views) in &current_bucket_state.pages {
            insert_statement
                .execute(params![
                    current_bucket_state.bucket_start_millis,
                    path_key.hash as i64,
                    path_key.len as i64,
                    *page_views as i64
                ])
                .map_err(|error| format!("failed inserting pageviews row: {error}"))?;
        }
    }

    transaction
        .commit()
        .map_err(|error| format!("failed committing flush transaction: {error}"))?;

    Ok(())
}

pub(crate) fn get_total_for_bucket(
    connection: &mut Connection,
    bucket_start_millis: i64,
) -> Result<u64, String> {
    let result = connection.query_row(
        "SELECT total_page_views FROM totals_hourly WHERE bucket_start_millis = ?1",
        params![bucket_start_millis],
        |row| row.get::<_, i64>(0),
    );

    match result {
        Ok(value) => Ok(value.max(0) as u64),
        Err(rusqlite::Error::QueryReturnedNoRows) => Ok(0),
        Err(error) => Err(format!("failed querying totals_hourly: {error}")),
    }
}

pub(crate) fn hash_len_key(value: &str) -> HashLenKey {
    let hash = CRC64.checksum(value.as_bytes());
    let len = value.len().min(u16::MAX as usize) as u16;
    HashLenKey { hash, len }
}

pub(crate) fn now_utc_millis() -> i64 {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_else(|_| Duration::from_millis(0));

    duration.as_millis().min(i64::MAX as u128) as i64
}

pub(crate) fn floor_to_hour_bucket_start(unix_millis: i64) -> i64 {
    unix_millis - unix_millis.rem_euclid(ONE_HOUR_MILLIS)
}
