mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::connect_info::IntoMakeServiceWithConnectInfo;
use axum::http::{Request, StatusCode};
use deadpool_postgres::{Config as PgConfig, Runtime};
use tokio_postgres::NoTls;
use tower::Service;

use common::testdb::TestDb;
use serial_test::serial;
use tidx::api;
use tidx::broadcast::Broadcaster;
use tidx::metrics;

fn make_pools(pool: tidx::db::Pool) -> (HashMap<u64, tidx::db::Pool>, u64) {
    let mut pools = HashMap::new();
    let chain_id = 1u64;
    pools.insert(chain_id, pool);
    (pools, chain_id)
}

/// Chain IDs /status reports for a pool: its sync_state rows, else the
/// configured chain.
async fn status_chain_ids(pool: &tidx::db::Pool, configured: u64) -> Vec<u64> {
    let ids: Vec<u64> = tidx::sync::writer::load_all_sync_states(pool)
        .await
        .unwrap()
        .iter()
        .map(|state| state.chain_id)
        .collect();
    if ids.is_empty() {
        vec![configured]
    } else {
        ids
    }
}

async fn make_test_service(
    pools: HashMap<u64, tidx::db::Pool>,
    chain_id: u64,
    broadcaster: Arc<Broadcaster>,
) -> impl Service<Request<Body>, Response = axum::response::Response, Error = std::convert::Infallible>
{
    let mut svc: IntoMakeServiceWithConnectInfo<Router, SocketAddr> =
        api::router(pools, chain_id, broadcaster)
            .unwrap()
            .into_make_service_with_connect_info::<SocketAddr>();
    svc.call(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap()
}

// ============================================================================
// /status endpoint returns in-memory watermarks (no table scans)
// ============================================================================

#[tokio::test]
#[serial(db)]
async fn test_status_includes_postgres_watermarks() {
    let db = TestDb::new().await;
    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());
    let mut app = make_test_service(pools, chain_id, broadcaster).await;

    // Set watermarks via the same atomics the writer uses
    for id in status_chain_ids(&db.pool, chain_id).await {
        metrics::update_sink_watermark(id, "postgres", "blocks", 999_000);
        metrics::update_sink_watermark(id, "postgres", "txs", 999_000);
        metrics::update_sink_watermark(id, "postgres", "logs", 998_000);
        metrics::update_sink_watermark(id, "postgres", "receipts", 997_000);
    }

    let response = app
        .call(
            Request::builder()
                .uri("/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();

    assert_eq!(json["ok"], true);

    let chains = json["chains"].as_array().expect("chains should be array");
    assert!(!chains.is_empty(), "expected at least one chain");

    let chain = &chains[0];
    let pg = &chain["postgres"];
    assert!(!pg.is_null(), "expected postgres watermarks in response");
    assert!(
        pg["blocks"].as_i64().unwrap() >= 999_000,
        "blocks watermark should be >= 999_000, got {:?}",
        pg["blocks"]
    );
    assert!(
        pg["txs"].as_i64().unwrap() >= 999_000,
        "txs watermark should be >= 999_000, got {:?}",
        pg["txs"]
    );
    assert!(
        pg["logs"].as_i64().unwrap() >= 998_000,
        "logs watermark should be >= 998_000, got {:?}",
        pg["logs"]
    );
    assert!(
        pg["receipts"].as_i64().unwrap() >= 997_000,
        "receipts watermark should be >= 997_000, got {:?}",
        pg["receipts"]
    );
}

#[tokio::test]
#[serial(db)]
async fn test_status_includes_configured_chain_when_sync_state_is_empty() {
    let db = TestDb::empty().await;
    db.truncate_all().await;
    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());
    let mut app = make_test_service(pools, chain_id, broadcaster).await;

    let response = app
        .call(
            Request::builder()
                .uri("/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();

    let chains = json["chains"].as_array().expect("chains should be array");
    assert_eq!(chains.len(), 1, "expected configured chain to be present");
    assert_eq!(chains[0]["chain_id"], 1);
}

/// Each chain's /status record shows only what that chain's sinks wrote.
#[tokio::test]
#[serial(db)]
async fn test_status_watermarks_are_per_chain() {
    const WRITTEN: u64 = 991_001;
    const IDLE: u64 = 991_002;
    let db = TestDb::empty().await;
    db.truncate_all().await;

    let now = chrono::Utc::now();
    let block = tidx::types::BlockRow {
        num: 5,
        hash: vec![5; 32],
        parent_hash: vec![4; 32],
        timestamp: now,
        timestamp_ms: now.timestamp_millis(),
        gas_limit: 30_000_000,
        gas_used: 21_000,
        miner: vec![0xaa; 20],
        extra_data: None,
        consensus_proposer: None,
    };
    tidx::sync::sink::SinkSet::new(db.pool.clone())
        .with_chain_id(WRITTEN)
        .write_blocks(&[block])
        .await
        .expect("write block");
    assert_eq!(
        metrics::get_sink_watermark(WRITTEN, "postgres", "blocks"),
        Some(5)
    );
    assert_eq!(
        metrics::get_sink_watermark(IDLE, "postgres", "blocks"),
        None
    );

    let pools = HashMap::from([(WRITTEN, db.pool.clone()), (IDLE, db.pool.clone())]);
    let mut app = make_test_service(pools, WRITTEN, Arc::new(Broadcaster::new())).await;
    let response = app
        .call(
            Request::builder()
                .uri("/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let chain = |chain_id: u64| {
        json["chains"]
            .as_array()
            .unwrap()
            .iter()
            .find(|chain| chain["chain_id"] == chain_id)
            .unwrap_or_else(|| panic!("chain {chain_id} missing from /status"))
            .clone()
    };

    let written = chain(WRITTEN);
    assert_eq!(written["postgres"]["blocks"], 5, "{written}");
    assert_eq!(written["postgres"]["blocks_count"], 1, "{written}");
    let idle = chain(IDLE);
    assert!(idle["postgres"].is_null(), "{idle}");
}

#[tokio::test]
#[serial(db)]
async fn test_status_uses_in_memory_gap_results() {
    let db = TestDb::empty().await;
    db.truncate_all().await;
    metrics::set_gap_ranges(1, "postgres", &[(2, 2)]);

    let conn = db.pool.get().await.expect("failed to get connection");
    for num in [1i64, 3] {
        conn.execute(
            r#"INSERT INTO blocks (num, hash, parent_hash, timestamp, timestamp_ms, gas_limit, gas_used, miner)
               VALUES ($1, $2, $3, NOW(), $4, 1000000, 100000, $5)"#,
            &[
                &num,
                &vec![num as u8; 32],
                &vec![(num - 1) as u8; 32],
                &(num * 1000),
                &vec![0u8; 20],
            ],
        )
        .await
        .expect("failed to insert block");
    }
    drop(conn);

    tidx::sync::writer::save_sync_state(
        &db.pool,
        &tidx::types::SyncState {
            chain_id: 1,
            head_num: 3,
            synced_num: 1,
            tip_num: 3,
            backfill_num: Some(1),
            sync_rate: None,
            started_at: Some(chrono::Utc::now()),
            pruned_below: 0,
        },
    )
    .await
    .expect("failed to seed sync state");
    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());
    let mut app = make_test_service(pools, chain_id, broadcaster).await;

    let response = app
        .call(
            Request::builder()
                .uri("/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    let chain = &json["chains"].as_array().unwrap()[0];

    assert_eq!(
        chain["gap_blocks"].as_i64(),
        Some(2),
        "status should still return the cheap live lag estimate"
    );
    assert_eq!(
        chain["gaps"],
        serde_json::json!([[2, 2]]),
        "status should return exact gaps already reported by the sync loop",
    );
}

#[tokio::test]
#[serial(db)]
async fn test_get_all_status_uses_single_pool_connection() {
    let db = TestDb::empty().await;
    db.truncate_all().await;
    metrics::set_gap_ranges(1, "postgres", &[]);

    tidx::sync::writer::save_sync_state(
        &db.pool,
        &tidx::types::SyncState {
            chain_id: 1,
            head_num: 20,
            synced_num: 10,
            tip_num: 20,
            backfill_num: Some(1),
            sync_rate: None,
            started_at: Some(chrono::Utc::now()),
            pruned_below: 0,
        },
    )
    .await
    .expect("failed to seed sync state");
    tidx::sync::writer::save_archive_state(&db.pool, 1, 5, 20)
        .await
        .expect("failed to seed archive state");

    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");
    let pool = tidx::db::create_pool_with_size(&url, 1)
        .await
        .expect("failed to create single-connection pool");

    let statuses = tokio::time::timeout(
        std::time::Duration::from_secs(2),
        tidx::service::get_all_status(&pool),
    )
    .await
    .expect("status query timed out with a single-connection pool")
    .expect("status query failed");

    assert_eq!(statuses.len(), 1);
    assert_eq!(statuses[0].chain_id, 1);
    assert_eq!(statuses[0].backfill_remaining, 0);
    assert_eq!(statuses[0].archive_backfill_num, Some(5));
    assert_eq!(statuses[0].archive_tip_num, Some(20));
    assert_eq!(statuses[0].archive_backfill_remaining, Some(4));
    assert_eq!(statuses[0].gaps, vec![]);
}

#[tokio::test]
async fn test_status_surfaces_query_failures() {
    let broadcaster = Arc::new(Broadcaster::new());
    let mut pools = HashMap::new();
    let chain_id = 1u64;

    let mut cfg = PgConfig::new();
    cfg.url = Some("postgres://tidx:tidx@127.0.0.1:1/tidx?connect_timeout=1".to_string());
    let broken_pool = cfg
        .create_pool(Some(Runtime::Tokio1), NoTls)
        .expect("failed to create broken pool");
    pools.insert(chain_id, broken_pool);

    let mut app = make_test_service(pools, chain_id, broadcaster).await;

    let response = app
        .call(
            Request::builder()
                .uri("/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);

    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();

    assert_eq!(json["ok"], false);
    assert!(
        json["error"]
            .as_str()
            .unwrap_or_default()
            .contains("Failed to load status for chain 1"),
        "unexpected error body: {json:?}"
    );
}

// ============================================================================
// CLI HTTP proxy: when a real HTTP server is running, status is fetched via HTTP
// ============================================================================

#[tokio::test]
#[serial(db)]
async fn test_cli_proxy_via_http_server() {
    let db = TestDb::new().await;
    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());

    // Set watermarks so they appear in the response
    for id in status_chain_ids(&db.pool, chain_id).await {
        metrics::update_sink_watermark(id, "postgres", "blocks", 1_000_000);
        metrics::update_sink_watermark(id, "postgres", "txs", 1_000_000);
    }

    let router = api::router(pools, chain_id, broadcaster)
        .unwrap()
        .into_make_service_with_connect_info::<SocketAddr>();

    // Bind to a random available port
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("Failed to bind");
    let addr = listener.local_addr().unwrap();

    // Spawn server in background
    let server = tokio::spawn(async move {
        axum::serve(listener, router).await.expect("Server failed");
    });

    // Wait for server to be ready
    let client = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_millis(200))
        .timeout(std::time::Duration::from_secs(2))
        .build()
        .unwrap();

    let base_url = format!("http://127.0.0.1:{}", addr.port());

    // Poll health endpoint until ready (simulates CLI auto-probe)
    let mut ready = false;
    for _ in 0..20 {
        if client
            .get(format!("{base_url}/health"))
            .send()
            .await
            .is_ok()
        {
            ready = true;
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(ready, "HTTP server did not become ready");

    // Now fetch /status (same as CLI's run_via_http)
    let resp = client
        .get(format!("{base_url}/status"))
        .send()
        .await
        .expect("Failed to GET /status");

    assert_eq!(resp.status(), 200);

    let json: serde_json::Value = resp.json().await.expect("Failed to parse JSON");
    assert_eq!(json["ok"], true);

    let chains = json["chains"].as_array().expect("chains should be array");
    assert!(!chains.is_empty(), "expected at least one chain");

    // Verify watermarks are present (proving we got the fast in-memory path)
    let chain = &chains[0];
    let pg = &chain["postgres"];
    assert!(!pg.is_null(), "expected postgres watermarks via HTTP proxy");
    assert!(
        pg["blocks"].as_i64().unwrap() >= 1_000_000,
        "blocks watermark should be >= 1_000_000 via HTTP, got {:?}",
        pg["blocks"]
    );

    server.abort();
}

// ============================================================================
// CLI fallback: when no HTTP server is running, health probe fails gracefully
// ============================================================================

#[tokio::test]
async fn test_cli_health_probe_fails_when_no_server() {
    // Pick a port that nothing is listening on
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("Failed to bind");
    let port = listener.local_addr().unwrap().port();
    drop(listener); // Release the port immediately

    let client = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_millis(200))
        .timeout(std::time::Duration::from_millis(500))
        .build()
        .unwrap();

    // This should fail — simulates the CLI's auto-probe check
    let result = client
        .get(format!("http://127.0.0.1:{port}/health"))
        .send()
        .await;

    assert!(
        result.is_err(),
        "expected connection failure when no server is running"
    );
}

// ============================================================================
// Watermark fetch_max semantics: only increases, never decreases
// ============================================================================

#[test]
fn test_watermark_fetch_max_semantics() {
    // Set a high watermark
    metrics::update_sink_watermark(1, "postgres", "blocks", 2_000_000);
    let wm = metrics::get_sink_watermark(1, "postgres", "blocks");
    assert!(wm.unwrap() >= 2_000_000);

    // Attempt to set a lower value — should be ignored (fetch_max)
    metrics::update_sink_watermark(1, "postgres", "blocks", 100);
    let wm = metrics::get_sink_watermark(1, "postgres", "blocks");
    assert!(
        wm.unwrap() >= 2_000_000,
        "watermark should not decrease, got {:?}",
        wm
    );

    // Set a higher value — should succeed
    metrics::update_sink_watermark(1, "postgres", "blocks", 3_000_000);
    let wm = metrics::get_sink_watermark(1, "postgres", "blocks");
    assert!(wm.unwrap() >= 3_000_000);
}

#[test]
fn test_watermark_all_tables() {
    metrics::update_sink_watermark(1, "postgres", "blocks", 4_000_000);
    metrics::update_sink_watermark(1, "postgres", "txs", 4_000_000);
    metrics::update_sink_watermark(1, "postgres", "logs", 3_999_000);
    metrics::update_sink_watermark(1, "postgres", "receipts", 3_998_000);

    let (blocks, txs, logs, receipts) = metrics::get_sink_watermarks(1, "postgres");
    assert!(blocks.unwrap() >= 4_000_000);
    assert!(txs.unwrap() >= 4_000_000);
    assert!(logs.unwrap() >= 3_999_000);
    assert!(receipts.unwrap() >= 3_998_000);
}

// ============================================================================
// /status JSON shape: verify contract matches what CLI expects
// ============================================================================

#[tokio::test]
#[serial(db)]
async fn test_status_json_shape_for_cli() {
    let db = TestDb::new().await;
    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());
    let mut app = make_test_service(pools, chain_id, broadcaster).await;

    let response = app
        .call(
            Request::builder()
                .uri("/status")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();

    // Verify the JSON shape that print_http_status expects
    assert!(json["ok"].is_boolean());
    assert!(json["chains"].is_array());

    let chains = json["chains"].as_array().unwrap();
    if !chains.is_empty() {
        let chain = &chains[0];
        // Fields the CLI's print_http_status reads
        assert!(chain["chain_id"].is_number(), "chain_id should be number");
        assert!(chain["tip_num"].is_number() || chain["tip_num"].is_null());
        assert!(chain["synced_num"].is_number());
        assert!(chain["lag"].is_number());
    }
}
