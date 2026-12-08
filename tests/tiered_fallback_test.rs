//! Tiered-query degradation tests: a failing hot (PostgreSQL) arm must not
//! take down split queries the ClickHouse archive can serve.
//!
//! Run with: cargo test --test tiered_fallback_test
//! Requires: docker compose -f docker/local/docker-compose.yml up -d postgres clickhouse

mod common;

use chrono::{Duration, Utc};
use common::clickhouse::TestClickHouse;
use common::testdb::TestDb;
use serial_test::serial;

use tidx::clickhouse::ClickHouseEngine;
use tidx::config::ClickHouseConfig;
use tidx::db::run_migrations;
use tidx::db::tiered::{FdwTarget, bootstrap};
use tidx::query::EventSignature;
use tidx::service::{QueryOptions, execute_query_tiered};
use tidx::sync::ch_sink::ClickHouseSink;
use tidx::sync::writer::{set_hot_boundary, write_blocks, write_logs};
use tidx::types::{BlockRow, LogRow};

const CHAIN_ID: u64 = 999;
const CH_DB: &str = "tidx_repro_tiered_hot_arm";
const STRING_EVENT: &str = "TokenCreated(string name)";

fn make_log(block_num: i64, ts: chrono::DateTime<Utc>, selector: Option<Vec<u8>>) -> LogRow {
    LogRow {
        block_num,
        block_timestamp: ts,
        tx_hash: vec![block_num as u8; 32],
        address: vec![0xbb; 20],
        selector,
        data: vec![0x01],
        ..Default::default()
    }
}

fn make_block(num: i64, ts: chrono::DateTime<Utc>) -> BlockRow {
    BlockRow {
        num,
        hash: vec![num as u8; 32],
        parent_hash: vec![(num.wrapping_sub(1)) as u8; 32],
        timestamp: ts,
        timestamp_ms: ts.timestamp_millis(),
        gas_limit: 30_000_000,
        gas_used: 21_000,
        miner: vec![0xaa; 20],
        extra_data: None,
        consensus_proposer: None,
    }
}

/// Seeds ClickHouse with blocks 1..=20 and sets the hot boundary at block 10.
/// Returns None when ClickHouse is unavailable.
async fn setup_tiered_store() -> Option<(TestClickHouse, TestDb, ClickHouseEngine)> {
    let ch = TestClickHouse::new(CH_DB).expect("CH client");
    if ch.wait_for_ready().await.is_err() {
        common::skip("ClickHouse not available");
        return None;
    }
    ch.reset_database().await.expect("Failed to reset CH db");
    let sink = ClickHouseSink::new(&ch.url, CH_DB, None, None).expect("Failed to create CH sink");
    sink.ensure_schema_only().await.expect("CH schema");

    let db = TestDb::empty().await;
    // Each test drops the hot table; restore the schema before reuse.
    run_migrations(&db.pool).await.expect("migrations");
    db.truncate_all().await;

    // Full history (blocks 1..=20) is dual-written to the ClickHouse archive.
    let base_ts = Utc::now() - Duration::seconds(30);
    let blocks: Vec<_> = (1..=20)
        .map(|n| make_block(n, base_ts + Duration::seconds(n)))
        .collect();
    sink.write_blocks(&blocks).await.expect("CH blocks");
    set_hot_boundary(
        &db.pool,
        CHAIN_ID,
        10,
        Some(base_ts + Duration::seconds(10)),
    )
    .await
    .expect("set boundary");

    let engine = ClickHouseEngine::new(
        &ClickHouseConfig {
            enabled: true,
            url: ch.url.clone(),
            database: Some(CH_DB.to_string()),
            ..Default::default()
        },
        CHAIN_ID,
    )
    .expect("CH engine");

    Some((ch, db, engine))
}

/// Sets up tiered storage, then removes the hot PostgreSQL blocks table.
async fn setup_broken_hot_arm() -> Option<(TestClickHouse, TestDb, ClickHouseEngine)> {
    let (ch, db, engine) = setup_tiered_store().await?;

    // Break only the hot PostgreSQL arm; ClickHouse can still serve the query.
    let conn = db.pool.get().await.expect("conn");
    conn.execute("DROP TABLE blocks CASCADE", &[])
        .await
        .expect("drop hot table");
    drop(conn);

    Some((ch, db, engine))
}

/// A hot-arm failure on a descending split query must degrade to the
/// ClickHouse archive (it holds full history), not surface the error.
#[tokio::test]
#[serial(db)]
async fn test_desc_split_falls_back_to_clickhouse_when_hot_arm_fails() {
    let Some((_ch, db, engine)) = setup_broken_hot_arm().await else {
        return;
    };

    // Split-eligible descending head page (see plan_tiered_split): the hot
    // arm runs first and its failure degrades to the ClickHouse arm.
    let result = execute_query_tiered(
        &db.pool,
        Some(&engine),
        CHAIN_ID,
        "SELECT num FROM blocks ORDER BY num DESC LIMIT 5",
        &[],
        &QueryOptions {
            timeout_ms: 10_000,
            limit: 100,
        },
    )
    .await
    .expect("hot-arm failure must degrade to the ClickHouse arm, not error");

    let nums: Vec<i64> = result
        .rows
        .iter()
        .map(|r| r[0].as_i64().expect("num is an integer"))
        .collect();
    assert_eq!(
        nums,
        vec![20, 19, 18, 17, 16],
        "head page must come from the full ClickHouse history"
    );
    assert_eq!(result.engine.as_deref(), Some("tiered"));
}

/// The ascending split runs both arms concurrently; a hot-arm failure must
/// likewise degrade to the ClickHouse archive.
#[tokio::test]
#[serial(db)]
async fn test_asc_split_falls_back_to_clickhouse_when_hot_arm_fails() {
    let Some((_ch, db, engine)) = setup_broken_hot_arm().await else {
        return;
    };

    let result = execute_query_tiered(
        &db.pool,
        Some(&engine),
        CHAIN_ID,
        "SELECT num FROM blocks ORDER BY num ASC LIMIT 5",
        &[],
        &QueryOptions {
            timeout_ms: 10_000,
            limit: 100,
        },
    )
    .await
    .expect("hot-arm failure must degrade to the ClickHouse arm, not error");

    let nums: Vec<i64> = result
        .rows
        .iter()
        .map(|r| r[0].as_i64().expect("num is an integer"))
        .collect();
    assert_eq!(
        nums,
        vec![1, 2, 3, 4, 5],
        "ascending page must come from the full ClickHouse history"
    );
    assert_eq!(result.engine.as_deref(), Some("tiered"));
}

fn malformed_abi_string_data() -> Vec<u8> {
    let mut data = vec![0; 96];
    data[31] = 32; // offset to the dynamic string payload
    data[63] = 1; // one-byte string
    data[64] = 0xff; // invalid UTF-8
    data
}

fn abi_string_data(s: &str) -> Vec<u8> {
    let padded = s.len().div_ceil(32) * 32;
    let mut data = vec![0; 64 + padded];
    data[31] = 32; // offset to the dynamic string payload
    data[56..64].copy_from_slice(&(s.len() as u64).to_be_bytes());
    data[64..64 + s.len()].copy_from_slice(s.as_bytes());
    data
}

/// A string parameter compared with a '0x…'-shaped literal must match on
/// both tiers: the hot arm rewrites such literals to bytea escape form.
#[tokio::test]
#[serial(db)]
async fn test_hex_shaped_string_filter_matches_both_tiers() {
    let Some((ch, db, engine)) = setup_tiered_store().await else {
        return;
    };

    let name = "0x385193793fe875cd9f2341409563932023fb4fab";
    let signature = EventSignature::parse(STRING_EVENT).expect("event signature");
    let logs: Vec<_> = [9, 15]
        .into_iter()
        .map(|n| {
            let mut log = make_log(n, Utc::now(), Some(signature.topic0.to_vec()));
            log.data = abi_string_data(name);
            log
        })
        .collect();
    let sink = ClickHouseSink::new(&ch.url, CH_DB, None, None).expect("CH sink");
    sink.write_logs(&logs).await.expect("CH logs");
    write_logs(&db.pool, &logs[1..]).await.expect("PG logs");

    let sql = format!(
        "SELECT block_num, name FROM TokenCreated WHERE name = '{name}' ORDER BY block_num DESC LIMIT 10"
    );
    let result = execute_query_tiered(
        &db.pool,
        Some(&engine),
        CHAIN_ID,
        &sql,
        &[STRING_EVENT],
        &QueryOptions {
            timeout_ms: 10_000,
            limit: 100,
        },
    )
    .await
    .expect("tiered query");

    let nums: Vec<i64> = result
        .rows
        .iter()
        .map(|r| r[0].as_i64().expect("block_num is an integer"))
        .collect();
    assert_eq!(nums, vec![15, 9]);
    assert_eq!(result.rows[0][1].as_str(), Some(name));
}

/// A decoded event parameter named like a block column is not a block
/// bound: the query must still read archived events.
#[tokio::test]
#[serial(db)]
async fn test_event_param_named_num_is_not_a_block_bound() {
    let Some((ch, db, engine)) = setup_tiered_store().await else {
        return;
    };

    const PING: &str = "Ping(uint256 num)";
    let signature = EventSignature::parse(PING).expect("event signature");
    let logs: Vec<_> = [9, 15]
        .into_iter()
        .map(|n| {
            let mut log = make_log(n, Utc::now(), Some(signature.topic0.to_vec()));
            let mut data = vec![0; 32];
            data[31] = 100;
            log.data = data;
            log
        })
        .collect();
    let sink = ClickHouseSink::new(&ch.url, CH_DB, None, None).expect("CH sink");
    sink.write_logs(&logs).await.expect("CH logs");
    write_logs(&db.pool, &logs[1..]).await.expect("PG logs");

    // DISTINCT keeps it off the split; the bound is on the decoded param.
    let result = execute_query_tiered(
        &db.pool,
        Some(&engine),
        CHAIN_ID,
        "SELECT DISTINCT block_num FROM Ping WHERE num >= 50 ORDER BY block_num",
        &[PING],
        &QueryOptions {
            timeout_ms: 10_000,
            limit: 100,
        },
    )
    .await
    .expect("tiered query");

    let nums: Vec<i64> = result
        .rows
        .iter()
        .map(|r| r[0].as_i64().expect("block_num is an integer"))
        .collect();
    assert_eq!(nums, vec![9, 15]);
}

/// PostgreSQL decoding errors carry the user-visible query semantics. They
/// must surface instead of degrading to ClickHouse, which replaces bad UTF-8.
#[tokio::test]
#[serial(db)]
async fn test_split_surfaces_hot_postgres_abi_decode_error() {
    let Some((ch, db, engine)) = setup_tiered_store().await else {
        return;
    };

    let signature = EventSignature::parse(STRING_EVENT).expect("event signature");
    let mut log = make_log(20, Utc::now(), Some(signature.topic0.to_vec()));
    log.data = malformed_abi_string_data();

    let sink = ClickHouseSink::new(&ch.url, CH_DB, None, None).expect("CH sink");
    sink.write_logs(std::slice::from_ref(&log))
        .await
        .expect("CH log");
    write_logs(&db.pool, std::slice::from_ref(&log))
        .await
        .expect("PG log");

    let sql = "SELECT block_num, name FROM TokenCreated ORDER BY block_num DESC LIMIT 1";
    let cold = engine
        .query_user(sql, &[STRING_EVENT], 10_000, 100)
        .await
        .expect("ClickHouse accepts malformed UTF-8 bytes");
    assert_eq!(cold.row_count, 1);

    let err = execute_query_tiered(
        &db.pool,
        Some(&engine),
        CHAIN_ID,
        sql,
        &[STRING_EVENT],
        &QueryOptions {
            timeout_ms: 10_000,
            limit: 100,
        },
    )
    .await
    .expect_err("PostgreSQL ABI decoding error must surface");

    let message = err.to_string();
    assert!(
        message.contains("invalid byte sequence") && message.contains("22021"),
        "expected PostgreSQL UTF-8 decoding error, got: {message:?}"
    );
}

/// A degraded logs query must keep PostgreSQL's NULL-selector representation:
/// ClickHouse stores missing selectors as '', which the degrade path rewrites
/// back to NULL.
#[tokio::test]
#[serial(db)]
async fn test_degraded_split_preserves_null_selector() {
    let Some((ch, db, engine)) = setup_broken_hot_arm().await else {
        return;
    };

    // Full log history in the ClickHouse archive; block 20's log has no selector.
    let sink = ClickHouseSink::new(&ch.url, CH_DB, None, None).expect("CH sink");
    let base_ts = Utc::now() - Duration::seconds(30);
    let logs: Vec<_> = (1..=20)
        .map(|n| {
            make_log(
                n,
                base_ts + Duration::seconds(n),
                (n != 20).then(|| vec![0xdd; 4]),
            )
        })
        .collect();
    sink.write_logs(&logs).await.expect("CH logs");

    // Break the hot PostgreSQL arm for the logs shape too.
    let conn = db.pool.get().await.expect("conn");
    conn.execute("DROP TABLE logs CASCADE", &[])
        .await
        .expect("drop hot logs table");
    drop(conn);

    let result = execute_query_tiered(
        &db.pool,
        Some(&engine),
        CHAIN_ID,
        "SELECT block_num, selector FROM logs ORDER BY block_num DESC LIMIT 2",
        &[],
        &QueryOptions {
            timeout_ms: 10_000,
            limit: 100,
        },
    )
    .await
    .expect("hot-arm failure must degrade to the ClickHouse arm, not error");

    let rows: Vec<(i64, &serde_json::Value)> = result
        .rows
        .iter()
        .map(|r| (r[0].as_i64().expect("block_num is an integer"), &r[1]))
        .collect();
    assert_eq!(rows[0].0, 20);
    assert!(
        rows[0].1.is_null(),
        "missing selector must degrade as NULL, got {:?}",
        rows[0].1
    );
    assert_eq!(rows[1].0, 19);
    assert_eq!(rows[1].1.as_str(), Some("0xdddddddd"));
}

/// The boundary block is the last cold block: a split-ineligible query whose
/// lower bound includes it must read the archive, not hot-only PostgreSQL.
#[tokio::test]
#[serial(db)]
async fn test_bound_at_boundary_block_reads_archive() {
    let Some((_ch, db, engine)) = setup_tiered_store().await else {
        return;
    };

    let base_ts = Utc::now() - Duration::seconds(30);
    let hot: Vec<_> = (11..=20)
        .map(|n| make_block(n, base_ts + Duration::seconds(n)))
        .collect();
    write_blocks(&db.pool, &hot).await.expect("PG blocks");

    for (sql, expected) in [
        (
            "SELECT DISTINCT num FROM blocks WHERE num >= 10 ORDER BY num LIMIT 3",
            vec![10, 11, 12],
        ),
        ("SELECT DISTINCT num FROM blocks WHERE num = 10", vec![10]),
        (
            "SELECT DISTINCT num FROM blocks WHERE num IN (10, 11) ORDER BY num",
            vec![10, 11],
        ),
    ] {
        let result = execute_query_tiered(
            &db.pool,
            Some(&engine),
            CHAIN_ID,
            sql,
            &[],
            &QueryOptions {
                timeout_ms: 10_000,
                limit: 100,
            },
        )
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e:#}"));
        let nums: Vec<i64> = result
            .rows
            .iter()
            .map(|r| r[0].as_i64().expect("num is an integer"))
            .collect();
        assert_eq!(nums, expected, "{sql}");
    }
}

/// ClickHouse rejects backslashes in quoted identifiers, so a split query
/// with one has no cold arm. A descending page the hot arm fills must still
/// be served from PostgreSQL.
#[tokio::test]
#[serial(db)]
async fn test_desc_split_serves_backslash_alias_from_hot_arm() {
    let Some((_ch, db, engine)) = setup_tiered_store().await else {
        return;
    };

    let base_ts = Utc::now() - Duration::seconds(30);
    let hot: Vec<_> = (11..=20)
        .map(|n| make_block(n, base_ts + Duration::seconds(n)))
        .collect();
    write_blocks(&db.pool, &hot).await.expect("PG blocks");

    let result = execute_query_tiered(
        &db.pool,
        Some(&engine),
        CHAIN_ID,
        r#"SELECT num AS "a\b" FROM blocks ORDER BY num DESC LIMIT 5"#,
        &[],
        &QueryOptions {
            timeout_ms: 10_000,
            limit: 100,
        },
    )
    .await
    .expect("the hot arm fills the page without ClickHouse");

    assert_eq!(result.columns, vec![r"a\b".to_string()]);
    let nums: Vec<i64> = result
        .rows
        .iter()
        .map(|r| r[0].as_i64().expect("num is an integer"))
        .collect();
    assert_eq!(nums, vec![20, 19, 18, 17, 16]);
    assert_eq!(result.engine.as_deref(), Some("tiered"));
}

/// A hot-arm failure on a split query ClickHouse would reject natively (a
/// backslash in a quoted identifier) must degrade to the archive, which it
/// reads through the pg_clickhouse foreign tables.
#[tokio::test]
#[serial(db)]
async fn test_desc_split_backslash_alias_falls_back_to_fdw_when_hot_arm_fails() {
    // Unbounded, and bounded to the hot window (which plain PostgreSQL
    // would otherwise serve, with the same missing table).
    // Ascending and bounded: the split hands it to plain PostgreSQL.
    for (sql, expected) in [
        (
            r#"SELECT num AS "a\b" FROM blocks ORDER BY num DESC LIMIT 5"#,
            vec![20, 19, 18, 17, 16],
        ),
        (
            r#"SELECT num AS "a\b" FROM blocks WHERE num > 10 ORDER BY num DESC LIMIT 5"#,
            vec![20, 19, 18, 17, 16],
        ),
        (
            r#"SELECT num AS "a\b" FROM blocks WHERE num > 10 ORDER BY num ASC LIMIT 5"#,
            vec![11, 12, 13, 14, 15],
        ),
    ] {
        backslash_alias_falls_back_to_fdw_when_hot_arm_fails(sql, expected).await;
    }
}

async fn backslash_alias_falls_back_to_fdw_when_hot_arm_fails(sql: &str, expected: Vec<i64>) {
    let Some((_ch, db, engine)) = setup_tiered_store().await else {
        return;
    };
    let fdw_url =
        std::env::var("TIDX_TEST_FDW_URL").unwrap_or_else(|_| "http://clickhouse:8123".into());
    let target = FdwTarget::new(&fdw_url, CH_DB.to_string(), None, None).unwrap();
    if let Err(e) = bootstrap(&db.pool, &target, None, CHAIN_ID).await {
        common::skip(&format!("pg_clickhouse not available ({e:#})"));
        return;
    }
    // Break only the hot PostgreSQL arm, after the foreign tables exist.
    let conn = db.pool.get().await.expect("conn");
    conn.execute("DROP TABLE blocks CASCADE", &[])
        .await
        .expect("drop hot table");
    drop(conn);

    let result = execute_query_tiered(
        &db.pool,
        Some(&engine),
        CHAIN_ID,
        sql,
        &[],
        &QueryOptions {
            timeout_ms: 10_000,
            limit: 100,
        },
    )
    .await;

    let conn = db.pool.get().await.expect("conn");
    conn.batch_execute("DROP SERVER IF EXISTS tidx_clickhouse CASCADE")
        .await
        .expect("drop FDW server");
    drop(conn);

    let result = result.unwrap_or_else(|e| panic!("the FDW fallback serves {sql}: {e:#}"));
    let nums: Vec<i64> = result
        .rows
        .iter()
        .map(|r| r[0].as_i64().expect("num is an integer"))
        .collect();
    assert_eq!(nums, expected, "{sql}");
    assert_eq!(result.engine.as_deref(), Some("tiered"));
}

/// The pg_clickhouse degrade path for a query native ClickHouse rejects
/// restores NULL for missing selectors too.
#[tokio::test]
#[serial(db)]
async fn test_fdw_degraded_split_preserves_null_selector() {
    // Descending through the split, and ascending within the hot window
    // through plain PostgreSQL. Blocks 11 and 20 have no selector.
    for (sql, null_block, next_block) in [
        (
            r#"SELECT block_num, selector AS "s\x" FROM logs ORDER BY block_num DESC LIMIT 2"#,
            20,
            19,
        ),
        (
            r#"SELECT block_num, selector AS "s\x" FROM logs WHERE block_num > 10 ORDER BY block_num ASC LIMIT 2"#,
            11,
            12,
        ),
    ] {
        fdw_degraded_split_preserves_null_selector(sql, null_block, next_block).await;
    }
}

async fn fdw_degraded_split_preserves_null_selector(sql: &str, null_block: i64, next_block: i64) {
    let Some((ch, db, engine)) = setup_tiered_store().await else {
        return;
    };
    let sink = ClickHouseSink::new(&ch.url, CH_DB, None, None).expect("CH sink");
    let base_ts = Utc::now() - Duration::seconds(30);
    let logs: Vec<_> = (1..=20)
        .map(|n| {
            make_log(
                n,
                base_ts + Duration::seconds(n),
                (n != 11 && n != 20).then(|| vec![0xdd; 4]),
            )
        })
        .collect();
    sink.write_logs(&logs).await.expect("CH logs");

    let fdw_url =
        std::env::var("TIDX_TEST_FDW_URL").unwrap_or_else(|_| "http://clickhouse:8123".into());
    let target = FdwTarget::new(&fdw_url, CH_DB.to_string(), None, None).unwrap();
    if let Err(e) = bootstrap(&db.pool, &target, None, CHAIN_ID).await {
        common::skip(&format!("pg_clickhouse not available ({e:#})"));
        return;
    }
    let conn = db.pool.get().await.expect("conn");
    conn.execute("DROP TABLE logs CASCADE", &[])
        .await
        .expect("drop hot logs table");
    drop(conn);

    let result = execute_query_tiered(
        &db.pool,
        Some(&engine),
        CHAIN_ID,
        sql,
        &[],
        &QueryOptions {
            timeout_ms: 10_000,
            limit: 100,
        },
    )
    .await;

    let conn = db.pool.get().await.expect("conn");
    conn.batch_execute("DROP SERVER IF EXISTS tidx_clickhouse CASCADE")
        .await
        .expect("drop FDW server");
    drop(conn);

    let result = result.unwrap_or_else(|e| panic!("the FDW fallback serves {sql}: {e:#}"));
    assert_eq!(result.rows[0][0].as_i64(), Some(null_block), "{sql}");
    assert_eq!(result.rows[0][1], serde_json::Value::Null, "{sql}");
    assert_eq!(result.rows[1][0].as_i64(), Some(next_block), "{sql}");
    assert!(result.rows[1][1].is_string(), "{sql}");
}

/// A query native ClickHouse rejects goes straight to pg_clickhouse, so a
/// short deadline is spent there rather than on a native retry gate.
#[tokio::test]
#[serial(db)]
async fn test_backslash_alias_short_deadline_reads_archive_through_fdw() {
    let Some((_ch, db, engine)) = setup_tiered_store().await else {
        return;
    };
    let fdw_url =
        std::env::var("TIDX_TEST_FDW_URL").unwrap_or_else(|_| "http://clickhouse:8123".into());
    let target = FdwTarget::new(&fdw_url, CH_DB.to_string(), None, None).unwrap();
    if let Err(e) = bootstrap(&db.pool, &target, None, CHAIN_ID).await {
        common::skip(&format!("pg_clickhouse not available ({e:#})"));
        return;
    }

    let result = execute_query_tiered(
        &db.pool,
        Some(&engine),
        CHAIN_ID,
        r#"SELECT num AS "a\b" FROM blocks ORDER BY num ASC LIMIT 5"#,
        &[],
        &QueryOptions {
            timeout_ms: 200,
            limit: 100,
        },
    )
    .await;

    let conn = db.pool.get().await.expect("conn");
    conn.batch_execute("DROP SERVER IF EXISTS tidx_clickhouse CASCADE")
        .await
        .expect("drop FDW server");
    drop(conn);

    let result = result.unwrap_or_else(|e| panic!("the FDW path serves the query: {e:#}"));
    let nums: Vec<i64> = result
        .rows
        .iter()
        .map(|r| r[0].as_i64().expect("num is an integer"))
        .collect();
    assert_eq!(nums, vec![1, 2, 3, 4, 5]);
}

/// A split shape native ClickHouse can't run, which the split declines
/// (ascending here), reads the archive through pg_clickhouse with NULL
/// selectors restored.
#[tokio::test]
#[serial(db)]
async fn test_declined_backslash_split_restores_null_selector_through_fdw() {
    let Some((ch, db, engine)) = setup_tiered_store().await else {
        return;
    };
    let sink = ClickHouseSink::new(&ch.url, CH_DB, None, None).expect("CH sink");
    let base_ts = Utc::now() - Duration::seconds(30);
    let logs: Vec<_> = (1..=20)
        .map(|n| {
            make_log(
                n,
                base_ts + Duration::seconds(n),
                (n != 1).then(|| vec![0xdd; 4]),
            )
        })
        .collect();
    sink.write_logs(&logs).await.expect("CH logs");
    let fdw_url =
        std::env::var("TIDX_TEST_FDW_URL").unwrap_or_else(|_| "http://clickhouse:8123".into());
    let target = FdwTarget::new(&fdw_url, CH_DB.to_string(), None, None).unwrap();
    if let Err(e) = bootstrap(&db.pool, &target, None, CHAIN_ID).await {
        common::skip(&format!("pg_clickhouse not available ({e:#})"));
        return;
    }

    let result = execute_query_tiered(
        &db.pool,
        Some(&engine),
        CHAIN_ID,
        r#"SELECT block_num, selector AS "s\x" FROM logs ORDER BY block_num ASC LIMIT 2"#,
        &[],
        &QueryOptions {
            timeout_ms: 10_000,
            limit: 100,
        },
    )
    .await;

    let conn = db.pool.get().await.expect("conn");
    conn.batch_execute("DROP SERVER IF EXISTS tidx_clickhouse CASCADE")
        .await
        .expect("drop FDW server");
    drop(conn);

    let result = result.unwrap_or_else(|e| panic!("the FDW path serves the query: {e:#}"));
    assert_eq!(result.rows[0][0].as_i64(), Some(1));
    assert_eq!(result.rows[0][1], serde_json::Value::Null);
    assert_eq!(result.rows[1][0].as_i64(), Some(2));
    assert!(result.rows[1][1].is_string());
}
