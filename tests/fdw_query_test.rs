//! PostgreSQL-over-ClickHouse (`engine=postgres&source=clickhouse`) query tests.
//!
//! Run with: cargo test --test fdw_query_test
//! Requires: docker compose -f docker/local/docker-compose.yml up -d postgres clickhouse
//! (PostgreSQL with the pg_clickhouse extension). `TIDX_TEST_FDW_URL` is the
//! ClickHouse URL as seen from the PostgreSQL container (default
//! `http://clickhouse:8123`, the compose service).

mod common;

use common::clickhouse::TestClickHouse;
use common::testdb::TestDb;
use serial_test::serial;

use tidx::db::tiered::{FdwTarget, bootstrap, refresh_boundary};
use tidx::query::EventSignature;
use tidx::service::{QueryOptions, execute_query_postgres_via_clickhouse};

const CHAIN_ID: u64 = 999;
const CH_DB: &str = "tidx_test_fdw_query";
const FIXED_EVENT: &str = "Fixed(bytes4 indexed tag, bytes4 value, bytes32 word)";

/// Bootstrap `ch.*` foreign tables over a fresh ClickHouse database.
/// Returns `None` (skip) when ClickHouse or pg_clickhouse is unavailable.
async fn setup() -> Option<(TestDb, TestClickHouse)> {
    let ch = TestClickHouse::new(CH_DB).expect("Failed to create ClickHouse client");
    if ch.wait_for_ready().await.is_err() {
        common::skip("ClickHouse not available");
        return None;
    }
    ch.reset_database().await.expect("Failed to reset database");
    ch.create_mock_logs_table()
        .await
        .expect("Failed to create logs table");

    let db = TestDb::empty().await;
    let fdw_url =
        std::env::var("TIDX_TEST_FDW_URL").unwrap_or_else(|_| "http://clickhouse:8123".into());
    let target = FdwTarget::new(&fdw_url, CH_DB.to_string(), None, None).unwrap();
    if let Err(e) = bootstrap(&db.pool, &target, None, CHAIN_ID).await {
        common::skip(&format!("pg_clickhouse not available ({e:#})"));
        teardown(&db).await;
        return None;
    }
    // bootstrap's DDL never contacts ClickHouse; probe the FDW connection.
    let conn = db.pool.get().await.unwrap();
    let probe = conn
        .query_one("SELECT count(*) FROM ch.logs", &[])
        .await
        .map_err(anyhow::Error::from);
    drop(conn);
    if let Err(e) = probe {
        common::skip(&format!(
            "ClickHouse unreachable from PostgreSQL at {fdw_url} ({e:#})"
        ));
        teardown(&db).await;
        return None;
    }
    Some((db, ch))
}

/// Drop the FDW server (and its foreign tables/views) so other suites see
/// plain PostgreSQL.
async fn teardown(db: &TestDb) {
    let conn = db.pool.get().await.unwrap();
    conn.batch_execute("DROP SERVER IF EXISTS tidx_clickhouse CASCADE")
        .await
        .unwrap();
}

#[tokio::test]
#[serial(db)]
async fn test_fdw_empty_event_result_keeps_columns() {
    let Some((db, _ch)) = setup().await else {
        return;
    };

    let result = execute_query_postgres_via_clickhouse(
        &db.pool,
        r#"SELECT block_num, "from", "to", "value" FROM Transfer WHERE block_num < 0"#,
        &["Transfer(address indexed from, address indexed to, uint256 value)"],
        &QueryOptions::default(),
    )
    .await;
    teardown(&db).await;

    let result = result.expect("FDW query failed");
    assert_eq!(result.row_count, 0);
    assert_eq!(result.columns, ["block_num", "from", "to", "value"]);
}

#[tokio::test]
#[serial(db)]
async fn test_fdw_fixed_bytes_returns_declared_width() {
    let Some((db, ch)) = setup().await else {
        return;
    };

    let selector = format!(
        "0x{}",
        EventSignature::parse(FIXED_EVENT).unwrap().topic0_hex()
    );
    let tag = format!("0xcafebabe{}", "00".repeat(28));
    let word = "11".repeat(32);
    let data = format!("0xdeadbeef{}{word}", "00".repeat(28));
    let zero = format!("0x{}", "00".repeat(32));
    let opts = QueryOptions::default();
    // Fallible body so teardown always runs before any assertion.
    let result = async {
        ch.insert_mock_log(
            1,
            0,
            0,
            &zero,
            "0x1111111111111111111111111111111111111111",
            &selector,
            &tag,
            &zero,
            &zero,
            &data,
        )
        .await?;
        let all = execute_query_postgres_via_clickhouse(
            &db.pool,
            r#"SELECT tag, "value", word FROM Fixed"#,
            &[FIXED_EVENT],
            &opts,
        )
        .await?;
        let filtered = execute_query_postgres_via_clickhouse(
            &db.pool,
            r#"SELECT "value" FROM Fixed WHERE "tag" = '0xcafebabe'"#,
            &[FIXED_EVENT],
            &opts,
        )
        .await?;
        let nested = execute_query_postgres_via_clickhouse(
            &db.pool,
            r#"SELECT * FROM (SELECT "tag" FROM Fixed) q WHERE "tag" = '0xcafebabe'"#,
            &[FIXED_EVENT],
            &opts,
        ).await?;
        let unrelated = execute_query_postgres_via_clickhouse(
            &db.pool,
            r#"WITH q AS (SELECT '0xcafebabe' AS tag) SELECT q.tag FROM q CROSS JOIN Fixed WHERE q."tag" = '0xcafebabe'"#,
            &[FIXED_EVENT],
            &opts,
        ).await?;
        let capped = execute_query_postgres_via_clickhouse(
            &db.pool,
            r#"SELECT count(*) FROM (SELECT DISTINCT tx_hash, log_idx FROM Fixed WHERE "tag" = '0xcafebabe' LIMIT 1000) capped"#,
            &[FIXED_EVENT],
            &opts,
        ).await?;
        anyhow::Ok((all, filtered, nested, unrelated, capped))
    }
    .await;
    teardown(&db).await;

    let (all, filtered, nested, unrelated, capped) = result.expect("FDW query failed");
    assert_eq!(
        all.rows,
        [vec![
            serde_json::json!("0xcafebabe"),
            serde_json::json!("0xdeadbeef"),
            serde_json::json!(format!("0x{word}")),
        ]]
    );
    assert_eq!(filtered.rows, [vec![serde_json::json!("0xdeadbeef")]]);
    assert_eq!(nested.rows, [vec![serde_json::json!("0xcafebabe")]]);
    assert_eq!(unrelated.rows, nested.rows);
    assert_eq!(capped.rows, [vec![serde_json::json!(1)]]);
}

#[tokio::test]
#[serial(db)]
async fn test_fdw_rejects_backslash_literals_and_json_operators() {
    let Some((db, _ch)) = setup().await else {
        return;
    };

    let mut results = Vec::new();
    for sql in [
        r"SELECT block_num FROM logs WHERE address = 'a\b'",
        "SELECT data::jsonb -> 'a' FROM logs",
        "SELECT data::jsonb ->> 'a' FROM logs",
        "SELECT data::jsonb #>> ARRAY['a'] FROM logs",
        "SELECT CAST(data AS json) FROM logs",
        "SELECT block_num FROM logs WHERE address = 'a\nb'",
    ] {
        let result =
            execute_query_postgres_via_clickhouse(&db.pool, sql, &[], &QueryOptions::default())
                .await;
        results.push((sql, result));
    }
    teardown(&db).await;

    for (sql, result) in results {
        let err = result.err().map(|e| e.to_string()).unwrap_or_default();
        assert!(err.contains("that read ClickHouse"), "{sql}: {err}");
    }
}

const API_ROLE: &str = "tidx_test_fdw_api";

async fn create_api_role(db: &TestDb) {
    let conn = db.pool.get().await.unwrap();
    conn.batch_execute(&format!(
        "DO $$ BEGIN
           IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = '{API_ROLE}') THEN
             CREATE ROLE {API_ROLE} NOLOGIN;
           END IF;
         END $$"
    ))
    .await
    .unwrap();
}

async fn drop_api_role(db: &TestDb) {
    let conn = db.pool.get().await.unwrap();
    conn.batch_execute(&format!("DROP OWNED BY {API_ROLE}; DROP ROLE {API_ROLE}"))
        .await
        .unwrap();
}

/// Count `ch.logs` as the API role, the way a separate API pool queries.
async fn count_as_api_role(db: &TestDb) -> Result<i64, tokio_postgres::Error> {
    let mut conn = db.pool.get().await.unwrap();
    let tx = conn.transaction().await?;
    tx.batch_execute(&format!(
        "GRANT USAGE ON SCHEMA ch TO {API_ROLE};
         GRANT SELECT ON ch.logs TO {API_ROLE};
         SET LOCAL ROLE {API_ROLE}"
    ))
    .await?;
    let count = tx.query_one("SELECT count(*) FROM ch.logs", &[]).await?;
    Ok(count.get(0))
}

#[tokio::test]
#[serial(db)]
async fn test_fdw_api_role_needs_its_own_user_mapping() {
    let Some((db, _ch)) = setup().await else {
        return;
    };
    create_api_role(&db).await;
    let without_mapping = count_as_api_role(&db).await;

    // Re-bootstrap the way `tidx up` does when `postgres.api_url` is set.
    let fdw_url =
        std::env::var("TIDX_TEST_FDW_URL").unwrap_or_else(|_| "http://clickhouse:8123".into());
    let target = FdwTarget::new(&fdw_url, CH_DB.to_string(), None, None).unwrap();
    let rebootstrap = bootstrap(&db.pool, &target, Some((API_ROLE, Some(&target))), CHAIN_ID).await;
    let granted = api_role_can_select_ch(&db).await;
    let with_mapping = count_as_api_role(&db).await;
    let invoker_after_bootstrap = view_is_invoker(&db).await;
    refresh_boundary(&db.pool, CHAIN_ID).await.unwrap();
    let invoker_after_refresh = view_is_invoker(&db).await;
    // A view rewritten without the option (as an older tidx does) is restored
    // on refresh.
    db.pool
        .get()
        .await
        .unwrap()
        .batch_execute("ALTER VIEW tiered.blocks RESET (security_invoker)")
        .await
        .unwrap();
    let invoker_after_reset = view_is_invoker(&db).await;
    refresh_boundary(&db.pool, CHAIN_ID).await.unwrap();
    let invoker_restored = view_is_invoker(&db).await;

    // Without credentials the API role gets no mapping: its reads fail rather
    // than run through the writer's mapping.
    bootstrap(&db.pool, &target, Some((API_ROLE, None)), CHAIN_ID)
        .await
        .unwrap();
    let without_credentials = count_as_api_role(&db).await;
    let invoker_without_credentials = view_is_invoker(&db).await;
    // An older tidx's bootstrap leaves an API-role mapping but an unmarked
    // server: refresh keeps owner mode.
    bootstrap(&db.pool, &target, None, CHAIN_ID).await.unwrap();
    db.pool
        .get()
        .await
        .unwrap()
        .batch_execute(&format!(
            "CREATE USER MAPPING FOR {API_ROLE} SERVER tidx_clickhouse \
             OPTIONS (user 'default', password '')"
        ))
        .await
        .unwrap();
    refresh_boundary(&db.pool, CHAIN_ID).await.unwrap();
    let invoker_legacy_mapping = view_is_invoker(&db).await;

    // No separate API role: views keep the owner's mapping.
    bootstrap(&db.pool, &target, None, CHAIN_ID).await.unwrap();
    let invoker_without_api = view_is_invoker(&db).await;
    teardown(&db).await;
    drop_api_role(&db).await;

    let err = without_mapping.expect_err("API role must not read ch.* without a mapping");
    assert!(
        format!("{err:?}").contains("user mapping not found"),
        "unexpected error: {err:?}"
    );
    rebootstrap.expect("bootstrap with API role failed");
    assert_eq!(with_mapping.expect("API role FDW query failed"), 0);
    assert!(granted, "bootstrap must grant the API role SELECT on ch.*");
    assert!(invoker_after_bootstrap && invoker_after_refresh);
    assert!(!invoker_after_reset && invoker_restored);
    let err = without_credentials.expect_err("API role must not read without credentials");
    assert!(
        format!("{err:?}").contains("user mapping not found"),
        "unexpected error: {err:?}"
    );
    assert!(invoker_without_credentials);
    assert!(!invoker_legacy_mapping);
    assert!(!invoker_without_api);
}

const API_CH_USER: &str = "tidx_test_fdw_reader";
const API_CH_PASSWORD: &str = "reader-secret";

/// Cold `tiered.*` reads by the API role reach ClickHouse as `clickhouse.api_user`,
/// not through the view owner's (writer's) mapping.
#[tokio::test]
#[serial(db)]
async fn test_tiered_cold_reads_use_api_clickhouse_user() {
    let Some((db, ch)) = setup().await else {
        return;
    };
    create_api_role(&db).await;
    let fdw_url =
        std::env::var("TIDX_TEST_FDW_URL").unwrap_or_else(|_| "http://clickhouse:8123".into());
    let writer = FdwTarget::new(&fdw_url, CH_DB.to_string(), None, None).unwrap();
    let api_target = |password: &str| {
        FdwTarget::new(
            &fdw_url,
            CH_DB.to_string(),
            Some(API_CH_USER.into()),
            Some(password.into()),
        )
        .unwrap()
    };
    let zero = format!("0x{}", "00".repeat(32));

    // Fallible body so cleanup always runs before any assertion.
    let result = async {
        ch.query_raw(&format!(
            "CREATE USER OR REPLACE {API_CH_USER} IDENTIFIED BY '{API_CH_PASSWORD}'"
        ))
        .await?;
        ch.query_raw(&format!("GRANT SELECT ON {CH_DB}.* TO {API_CH_USER}"))
            .await?;
        // One cold row below the prune boundary, so the view has a ClickHouse arm.
        ch.insert_mock_log(
            5,
            0,
            0,
            &zero,
            &zero[..42],
            &zero,
            &zero,
            &zero,
            &zero,
            "0x",
        )
        .await?;
        db.pool
            .get()
            .await?
            .batch_execute(&format!(
                "INSERT INTO sync_state (chain_id, pruned_below) VALUES ({CHAIN_ID}, 10)
                 ON CONFLICT (chain_id) DO UPDATE SET pruned_below = 10, pruned_below_ts = NULL"
            ))
            .await?;

        // query_log outlives earlier runs, so count only this test's reads.
        let api_user_reads = || async {
            ch.query_raw("SYSTEM FLUSH LOGS").await?;
            anyhow::Ok(
                ch.query_raw(&format!(
                    "SELECT count() FROM system.query_log \
                     WHERE type = 'QueryFinish' AND user = '{API_CH_USER}' \
                     AND has(tables, '{CH_DB}.logs')"
                ))
                .await?
                .trim()
                .parse::<u64>()?,
            )
        };

        let boundary = bootstrap(
            &db.pool,
            &writer,
            Some((API_ROLE, Some(&api_target(API_CH_PASSWORD)))),
            CHAIN_ID,
        )
        .await?;
        let before = api_user_reads().await?;
        let cold = count_tiered_as_api_role(&db).await;
        let reads_as_api_user = api_user_reads().await? - before;

        // A wrong API password must fail: the writer's mapping never stands in.
        bootstrap(
            &db.pool,
            &writer,
            Some((API_ROLE, Some(&api_target("wrong")))),
            CHAIN_ID,
        )
        .await?;
        let wrong_password = count_tiered_as_api_role(&db).await;
        anyhow::Ok((boundary, cold, reads_as_api_user, wrong_password))
    }
    .await;
    teardown(&db).await;
    drop_api_role(&db).await;
    db.pool
        .get()
        .await
        .unwrap()
        .batch_execute(&format!(
            "DELETE FROM sync_state WHERE chain_id = {CHAIN_ID}"
        ))
        .await
        .unwrap();
    ch.query_raw(&format!("DROP USER IF EXISTS {API_CH_USER}"))
        .await
        .unwrap();

    let (boundary, cold, reads_as_api_user, wrong_password) = result.expect("test setup failed");
    assert_eq!(boundary, 10);
    assert_eq!(cold.expect("API role tiered read failed"), 1);
    assert!(
        reads_as_api_user > 0,
        "the cold read must reach ClickHouse as {API_CH_USER}"
    );
    let err = wrong_password.expect_err("a wrong API password must not fall back to the writer");
    assert!(
        format!("{err:?}").contains(API_CH_USER),
        "unexpected error: {err:?}"
    );
}

/// Count cold `tiered.logs` rows as the API role, with only the grants an
/// operator gives it (`public.*` and `tiered.*`); bootstrap grants `ch.*`.
async fn count_tiered_as_api_role(db: &TestDb) -> Result<i64, tokio_postgres::Error> {
    let mut conn = db.pool.get().await.unwrap();
    let tx = conn.transaction().await?;
    tx.batch_execute(&format!(
        "GRANT USAGE ON SCHEMA tiered TO {API_ROLE};
         GRANT SELECT ON public.logs, tiered.logs TO {API_ROLE};
         SET LOCAL ROLE {API_ROLE}"
    ))
    .await?;
    let count = tx
        .query_one(
            "SELECT count(*) FROM tiered.logs WHERE block_num <= 10",
            &[],
        )
        .await?;
    Ok(count.get(0))
}

/// Whether the API role may read `ch.logs`, from bootstrap's grants alone.
async fn api_role_can_select_ch(db: &TestDb) -> bool {
    let conn = db.pool.get().await.unwrap();
    conn.query_one(
        &format!("SELECT has_table_privilege('{API_ROLE}', 'ch.logs', 'SELECT')"),
        &[],
    )
    .await
    .unwrap()
    .get(0)
}

/// Whether `tiered.blocks` runs with the querying role's privileges and mapping.
async fn view_is_invoker(db: &TestDb) -> bool {
    let conn = db.pool.get().await.unwrap();
    conn.query_one(
        "SELECT coalesce('security_invoker=true' = ANY(c.reloptions), false)          FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace          WHERE n.nspname = 'tiered' AND c.relname = 'blocks'",
        &[],
    )
    .await
    .unwrap()
    .get(0)
}
