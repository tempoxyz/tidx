mod common;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::connect_info::IntoMakeServiceWithConnectInfo;
use axum::http::{Request, StatusCode};
use tower::Service;

use common::testdb::TestDb;
use serial_test::serial;
use tidx::api::{self, inject_block_filter};
use tidx::broadcast::{BlockUpdate, Broadcaster};
use tidx::config::HttpConfig;
use tidx::service::{PostgresQuery, QueryOptions};

fn make_pools(pool: tidx::db::Pool) -> (HashMap<u64, tidx::db::Pool>, u64) {
    let mut pools = HashMap::new();
    let chain_id = 1u64;
    pools.insert(chain_id, pool);
    (pools, chain_id)
}

/// Create a test service that includes ConnectInfo.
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

#[tokio::test]
#[serial(db)]
async fn test_health_endpoint() {
    let db = TestDb::empty().await;
    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());
    let mut app = make_test_service(pools, chain_id, broadcaster).await;

    let response = app
        .call(
            Request::builder()
                .uri("/health")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert_eq!(&body[..], b"OK");
}

#[tokio::test]
#[serial(db)]
async fn test_status_endpoint() {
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

    assert_eq!(json["ok"], true);
    assert!(json["version"].is_string());
    assert_ne!(json["version"].as_str().unwrap(), "");
    assert!(json["rev"].is_string());
    assert_ne!(json["rev"].as_str().unwrap(), "");
    assert!(json["chains"].is_array());
}

#[tokio::test]
#[serial(db)]
async fn test_query_select_blocks() {
    let db = TestDb::new().await;
    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());
    let mut app = make_test_service(pools, chain_id, broadcaster).await;

    let response = app
        .call(
            Request::builder()
                .method("GET")
                .uri("/query?sql=SELECT%20num,%20hash%20FROM%20blocks%20ORDER%20BY%20num%20DESC%20LIMIT%205&chainId=1")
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
    assert_eq!(json["columns"], serde_json::json!(["num", "hash"]));
    assert!(
        json["row_count"].as_u64().unwrap() > 0,
        "expected indexed blocks"
    );
}

#[tokio::test]
#[serial(db)]
async fn test_query_select_txs() {
    let db = TestDb::new().await;
    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());
    let mut app = make_test_service(pools, chain_id, broadcaster).await;

    let response = app
        .call(
            Request::builder()
                .method("GET")
                .uri("/query?sql=SELECT%20block_num,%20hash,%20%22from%22%20FROM%20txs%20LIMIT%2010&chainId=1")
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
    assert_eq!(
        json["columns"],
        serde_json::json!(["block_num", "hash", "from"])
    );
}

#[tokio::test]
#[serial(db)]
async fn test_query_select_logs() {
    let db = TestDb::new().await;
    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());
    let mut app = make_test_service(pools, chain_id, broadcaster).await;

    let response = app
        .call(
            Request::builder()
                .method("GET")
                .uri("/query?sql=SELECT%20block_num,%20address,%20selector%20FROM%20logs%20LIMIT%2010&chainId=1")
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
    // Logs table may be empty if no contracts emitted events
    let columns = json["columns"].as_array().unwrap();
    if !columns.is_empty() {
        assert_eq!(
            json["columns"],
            serde_json::json!(["block_num", "address", "selector"])
        );
    }
}

#[tokio::test]
#[serial(db)]
async fn test_query_with_signature_cte() {
    let db = TestDb::new().await;
    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());
    let mut app = make_test_service(pools, chain_id, broadcaster).await;

    // URL encode: spaces=%20, commas=%2C, parens=%28/%29
    let sig = "Transfer(address%20indexed%20from%2Caddress%20indexed%20to%2Cuint256%20value)";
    let uri =
        format!("/query?sql=SELECT%20*%20FROM%20Transfer%20LIMIT%205&chainId=1&signature={sig}");

    let response = app
        .call(
            Request::builder()
                .method("GET")
                .uri(&uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    let status = response.status();
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();

    // Signature CTE may fail if logs table is empty - 422 is acceptable
    if status == StatusCode::OK {
        assert_eq!(json["ok"], true);
        let columns = json["columns"].as_array().unwrap();
        if !columns.is_empty() {
            assert!(
                columns.iter().any(|c| c == "from"),
                "expected 'from' column"
            );
            assert!(columns.iter().any(|c| c == "to"), "expected 'to' column");
            assert!(
                columns.iter().any(|c| c == "value"),
                "expected 'value' column"
            );
        }
    } else {
        // 422 is acceptable if no matching logs exist
        assert!(
            status == StatusCode::UNPROCESSABLE_ENTITY,
            "unexpected status: {}, body: {}",
            status,
            json
        );
    }
}

#[tokio::test]
#[serial(db)]
async fn test_query_rejects_non_select() {
    let db = TestDb::empty().await;
    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());
    let mut app = make_test_service(pools, chain_id, broadcaster).await;

    let response = app
        .call(
            Request::builder()
                .method("GET")
                .uri("/query?sql=DELETE%20FROM%20blocks&chainId=1")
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
    assert!(json["error"].as_str().unwrap().contains("SELECT"));
}

#[tokio::test]
#[serial(db)]
async fn test_query_chain_id_param() {
    let db = TestDb::new().await;
    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());
    let mut app = make_test_service(pools, chain_id, broadcaster).await;

    // Query with explicit chainId (use point lookup to route to Postgres)
    let response = app
        .call(
            Request::builder()
                .method("GET")
                .uri("/query?sql=SELECT%20*%20FROM%20blocks%20WHERE%20num%20%3D%201&chainId=1")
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
}

#[tokio::test]
#[serial(db)]
async fn test_query_invalid_chain_id() {
    let db = TestDb::new().await;
    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());
    let mut app = make_test_service(pools, chain_id, broadcaster).await;

    let response = app
        .call(
            Request::builder()
                .method("GET")
                .uri("/query?sql=SELECT%201&chainId=99999")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);

    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();

    assert_eq!(json["ok"], false);
    assert!(json["error"].as_str().unwrap().contains("99999"));
}

#[tokio::test]
#[serial(db)]
async fn test_query_live_returns_sse() {
    let db = TestDb::new().await;
    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());
    let mut app = make_test_service(pools, chain_id, broadcaster).await;

    let response = app
        .call(
            Request::builder()
                .method("GET")
                .uri("/query?sql=SELECT%20num%20FROM%20blocks%20LIMIT%201&chainId=1&live=true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    let content_type = response
        .headers()
        .get("content-type")
        .map(|v| v.to_str().unwrap_or(""));
    assert!(
        content_type.unwrap_or("").contains("text/event-stream"),
        "expected SSE content-type, got {content_type:?}"
    );
}

#[tokio::test]
#[serial(db)]
async fn test_query_live_rejects_when_stream_capacity_reached() {
    let broadcaster = Arc::new(Broadcaster::new());
    let _receivers: Vec<_> = (0..20).map(|_| broadcaster.subscribe()).collect();
    let mut app = make_test_service(HashMap::new(), 1, broadcaster).await;

    let response = app
        .call(
            Request::builder()
                .method("GET")
                .uri("/query?sql=SELECT%20num%20FROM%20blocks%20LIMIT%201&chainId=1&live=true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    let body = tokio::time::timeout(
        Duration::from_secs(1),
        axum::body::to_bytes(response.into_body(), usize::MAX),
    )
    .await
    .expect("capacity stream should end")
    .unwrap();
    let body = std::str::from_utf8(&body).unwrap();
    assert!(body.contains("event: error"), "got: {body}");
    assert!(body.contains("Live stream capacity reached"), "got: {body}");
}

#[tokio::test]
#[serial(db)]
async fn test_query_live_streams_each_new_block() {
    let db = TestDb::empty().await;
    db.truncate_all().await;
    let now = chrono::Utc::now();
    let blocks: Vec<tidx::types::BlockRow> = (1..=4)
        .map(|num| tidx::types::BlockRow {
            num,
            hash: vec![num as u8; 32],
            parent_hash: vec![0; 32],
            timestamp: now,
            timestamp_ms: now.timestamp_millis(),
            gas_limit: 1,
            gas_used: 1,
            miner: vec![0; 20],
            extra_data: None,
            consensus_proposer: None,
        })
        .collect();
    tidx::sync::writer::write_blocks(&db.pool, &blocks)
        .await
        .unwrap();
    tidx::sync::writer::save_sync_state(
        &db.pool,
        &tidx::types::SyncState {
            chain_id: 1,
            synced_num: 2,
            tip_num: 2,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());
    let mut app = make_test_service(pools, chain_id, broadcaster.clone()).await;
    let response = app
        .call(
            Request::builder()
                .method("GET")
                .uri("/query?sql=SELECT%20num%20FROM%20blocks%20ORDER%20BY%20num&chainId=1&live=true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);

    // Blocks 3 and 4 arrive after the stream caught up to block 2.
    broadcaster.send(BlockUpdate {
        chain_id: 1,
        block_num: 4,
        block_hash: String::new(),
        tx_count: 0,
        log_count: 0,
        timestamp: now.timestamp(),
    });

    let mut body = response.into_body().into_data_stream();
    let mut events = String::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        while events.matches("event: result").count() < 3 {
            let chunk = futures::StreamExt::next(&mut body).await.unwrap().unwrap();
            events.push_str(std::str::from_utf8(&chunk).unwrap());
        }
    })
    .await
    .unwrap_or_else(|_| panic!("expected three results, got: {events}"));

    let rows: Vec<serde_json::Value> = events
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .map(|data| serde_json::from_str::<serde_json::Value>(data).unwrap()["rows"].clone())
        .collect();
    assert_eq!(
        rows,
        vec![
            serde_json::json!([[1], [2], [3], [4]]),
            serde_json::json!([[3]]),
            serde_json::json!([[4]]),
        ]
    );
}

fn live_test_block(num: i64, now: chrono::DateTime<chrono::Utc>) -> tidx::types::BlockRow {
    tidx::types::BlockRow {
        num,
        hash: vec![num as u8; 32],
        parent_hash: vec![0; 32],
        timestamp: now,
        timestamp_ms: now.timestamp_millis(),
        gas_limit: 1,
        gas_used: 1,
        miner: vec![0; 20],
        extra_data: None,
        consensus_proposer: None,
    }
}

/// The stream continues from the head of its own chain: neither another
/// chain's sync_state row nor the backfill pointer (`synced_num`) moves it.
#[tokio::test]
#[serial(db)]
async fn test_query_live_continues_from_the_chains_head() {
    let db = TestDb::empty().await;
    db.truncate_all().await;
    let now = chrono::Utc::now();
    let blocks: Vec<_> = (1..=2).map(|num| live_test_block(num, now)).collect();
    tidx::sync::writer::write_blocks(&db.pool, &blocks)
        .await
        .unwrap();
    for state in [
        // Another chain, listed first, far ahead.
        tidx::types::SyncState {
            chain_id: 0,
            synced_num: 1_000,
            tip_num: 1_000,
            ..Default::default()
        },
        // This chain: head at block 2, backfill pointer ahead of it.
        tidx::types::SyncState {
            chain_id: 1,
            synced_num: 100,
            tip_num: 2,
            ..Default::default()
        },
    ] {
        tidx::sync::writer::save_sync_state(&db.pool, &state)
            .await
            .unwrap();
    }

    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());
    let mut app = make_test_service(pools, chain_id, broadcaster.clone()).await;
    let response = app
        .call(
            Request::builder()
                .method("GET")
                .uri("/query?sql=SELECT%20num%20FROM%20blocks%20ORDER%20BY%20num&chainId=1&live=true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    let mut events = String::new();
    let mut wait_for_results = async |count: usize| {
        tokio::time::timeout(Duration::from_secs(10), async {
            while events.matches("event: result").count() < count {
                let chunk = futures::StreamExt::next(&mut body).await.unwrap().unwrap();
                events.push_str(std::str::from_utf8(&chunk).unwrap());
            }
        })
        .await
        .unwrap_or_else(|_| panic!("expected {count} results, got: {events}"));
        events.clone()
    };
    wait_for_results(1).await;

    // Block 3 lands after the initial result and is announced.
    tidx::sync::writer::write_blocks(&db.pool, &[live_test_block(3, now)])
        .await
        .unwrap();
    broadcaster.send(BlockUpdate {
        chain_id: 1,
        block_num: 3,
        block_hash: String::new(),
        tx_count: 0,
        log_count: 0,
        timestamp: now.timestamp(),
    });
    let events = wait_for_results(2).await;

    assert!(!events.contains("event: lagged"), "{events}");
    let rows: Vec<serde_json::Value> = events
        .lines()
        .filter_map(|line| line.strip_prefix("data: "))
        .map(|data| serde_json::from_str::<serde_json::Value>(data).unwrap()["rows"].clone())
        .collect();
    assert_eq!(
        rows,
        vec![serde_json::json!([[1], [2]]), serde_json::json!([[3]])]
    );
}

#[tokio::test]
#[serial(db)]
async fn live_query_ends_after_one_block_query_preparation_error() {
    let db = TestDb::empty().await;
    db.truncate_all().await;
    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());
    let mut app = make_test_service(pools, chain_id, broadcaster.clone()).await;
    // The query is within the size limit as sent. Printing it back with the block
    // filter adds a space after every comma, which puts the block query past it.
    let list = vec!["1"; 30_000].join(",");
    let response = app
        .call(
            Request::builder()
                .uri(format!(
                    "/query?sql=SELECT%20num%20FROM%20blocks%20WHERE%20num%20IN({list})&chainId=1&live=true"
                ))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    broadcaster.send(BlockUpdate {
        chain_id,
        block_num: 2,
        block_hash: String::new(),
        tx_count: 0,
        log_count: 0,
        timestamp: 0,
    });
    let body = tokio::time::timeout(
        Duration::from_secs(5),
        axum::body::to_bytes(response.into_body(), 8192),
    )
    .await
    .expect("stream must end")
    .unwrap();
    let events = std::str::from_utf8(&body).unwrap();
    assert_eq!(events.matches("event: result").count(), 1, "{events}");
    assert_eq!(events.matches("event: error").count(), 1, "{events}");
    assert!(events.contains("Query too large"), "{events}");
}

#[test]
fn test_live_block_query_matches_literal_block_filter() {
    // The block number is bound as $1 instead of spliced in, so the rewritten
    // SQL must be the same as for a literal block number.
    let sql = r#"SELECT "from", value FROM Transfer WHERE "to" = '0x00000000000000000000000000000000000000aa' ORDER BY log_idx"#;
    let signatures = ["Transfer(address indexed from, address indexed to, uint256 value)"];
    let options = QueryOptions {
        timeout_ms: 5000,
        limit: 100,
    };

    let filtered = inject_block_filter(sql).unwrap();
    let parameterized = PostgresQuery::new(&filtered, &signatures, &options).unwrap();
    let literal =
        PostgresQuery::new(&filtered.replace("$1", "123"), &signatures, &options).unwrap();

    assert_eq!(parameterized.sql().matches("$1").count(), 1);
    assert_eq!(parameterized.sql().replace("$1", "123"), literal.sql());
}

// Unit tests for inject_block_filter (no DB required)

#[test]
fn test_inject_block_filter_blocks_table() {
    let sql = "SELECT num, hash FROM blocks ORDER BY num DESC LIMIT 1";
    let filtered = inject_block_filter(sql).unwrap();
    assert!(filtered.contains("blocks.num = $1"), "got: {filtered}");
    assert!(filtered.contains("ORDER BY"), "should preserve ORDER BY");
}

#[test]
fn test_inject_block_filter_txs_table() {
    let sql = "SELECT * FROM txs ORDER BY block_num DESC LIMIT 10";
    let filtered = inject_block_filter(sql).unwrap();
    assert!(filtered.contains("txs.block_num = $1"), "got: {filtered}");
}

#[test]
fn test_inject_block_filter_logs_table() {
    let sql = "SELECT * FROM logs WHERE address = '0x123' ORDER BY block_num DESC";
    let filtered = inject_block_filter(sql).unwrap();
    assert!(filtered.contains("logs.block_num = $1"), "got: {filtered}");
    assert!(
        filtered.contains("address = '0x123'"),
        "should preserve existing WHERE"
    );
}

#[test]
fn test_inject_block_filter_with_existing_where() {
    let sql = "SELECT * FROM txs WHERE gas_used > 21000 ORDER BY block_num DESC";
    let filtered = inject_block_filter(sql).unwrap();
    assert!(filtered.contains("txs.block_num = $1"), "got: {filtered}");
    assert!(
        filtered.contains("gas_used > 21000"),
        "should preserve existing condition"
    );
}

#[test]
fn test_inject_block_filter_with_user_cte() {
    let sql = "WITH filtered AS (SELECT * FROM txs WHERE gas_used > 21000) SELECT * FROM filtered";
    let filtered = inject_block_filter(sql).unwrap();
    assert!(
        filtered.contains("filtered.block_num = $1"),
        "got: {filtered}"
    );
    assert!(
        filtered.contains("WITH filtered AS"),
        "should preserve user CTE"
    );
}

#[test]
fn test_inject_block_filter_uses_table_alias() {
    let sql = "SELECT t.hash FROM txs AS t WHERE t.gas_used > 21000 ORDER BY t.block_num DESC";
    let filtered = inject_block_filter(sql, 460).unwrap();
    assert!(filtered.contains("t.block_num = 460"), "got: {filtered}");
    assert!(
        !filtered.contains("txs.block_num"),
        "must not qualify with the hidden table name: {filtered}"
    );
}

#[test]
fn test_inject_block_filter_uses_implicit_table_alias() {
    let sql = "SELECT b.num, b.hash FROM blocks b ORDER BY b.num DESC LIMIT 1";
    let filtered = inject_block_filter(sql, 470).unwrap();
    assert!(filtered.contains("b.num = 470"), "got: {filtered}");
    assert!(!filtered.contains("blocks.num"), "got: {filtered}");
}

#[test]
fn test_inject_block_filter_preserves_quoted_alias() {
    let sql = r#"SELECT "Tx".hash FROM txs AS "Tx""#;
    let filtered = inject_block_filter(sql, 480).unwrap();
    assert!(
        filtered.contains(r#""Tx".block_num = 480"#),
        "got: {filtered}"
    );
}

#[test]
fn test_inject_block_filter_no_order_by() {
    let sql = "SELECT COUNT(*) FROM blocks LIMIT 1";
    let filtered = inject_block_filter(sql).unwrap();
    assert!(filtered.contains("blocks.num = $1"), "got: {filtered}");
}

#[test]
fn test_inject_block_filter_rejects_union() {
    let sql = "SELECT * FROM txs UNION SELECT * FROM logs";
    assert!(inject_block_filter(sql).is_err());
}

#[test]
fn test_inject_block_filter_rejects_non_select() {
    let sql = "INSERT INTO txs VALUES (1)";
    assert!(inject_block_filter(sql).is_err());
}

#[test]
fn test_inject_block_filter_where_keyword_in_string_literal() {
    let sql = "SELECT * FROM txs WHERE input = 'WHERE clause test'";
    let filtered = inject_block_filter(sql).unwrap();
    assert!(filtered.contains("txs.block_num = $1"), "got: {filtered}");
    assert!(
        filtered.contains("'WHERE clause test'"),
        "should preserve string literal"
    );
}

/// Create a test service with a custom HttpConfig.
async fn make_test_service_with_config(
    pools: HashMap<u64, tidx::db::Pool>,
    chain_id: u64,
    broadcaster: Arc<Broadcaster>,
    http_config: &HttpConfig,
) -> impl Service<Request<Body>, Response = axum::response::Response, Error = std::convert::Infallible>
{
    let mut svc: IntoMakeServiceWithConnectInfo<Router, SocketAddr> =
        api::router_with_options(pools, chain_id, broadcaster, HashMap::new(), http_config)
            .unwrap()
            .into_make_service_with_connect_info::<SocketAddr>();
    svc.call(SocketAddr::from(([127, 0, 0, 1], 0)))
        .await
        .unwrap()
}

#[tokio::test]
#[serial(db)]
async fn test_live_stream_closes_after_idle_timeout() {
    let db = TestDb::new().await;
    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());

    let http_config = HttpConfig {
        live_idle_timeout_secs: 1,
        ..Default::default()
    };
    let mut app =
        make_test_service_with_config(pools, chain_id, broadcaster.clone(), &http_config).await;

    let response = app
        .call(
            Request::builder()
                .method("GET")
                .uri("/query?sql=SELECT%20num%20FROM%20blocks%20LIMIT%201&chainId=1&live=true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    // Don't send any block updates — the idle timeout should close the stream
    let body = tokio::time::timeout(
        Duration::from_secs(10),
        axum::body::to_bytes(response.into_body(), usize::MAX),
    )
    .await
    .expect("stream should close within idle timeout")
    .unwrap();

    let body_str = std::str::from_utf8(&body).unwrap();
    assert!(
        body_str.contains("event: result"),
        "should have initial result: {body_str}"
    );
    assert!(
        body_str.contains("Stream idle timeout"),
        "should close with idle timeout error: {body_str}"
    );
}

#[tokio::test]
#[serial(db)]
async fn test_live_stream_closes_after_max_duration() {
    let db = TestDb::new().await;
    let broadcaster = Arc::new(Broadcaster::new());
    let (pools, chain_id) = make_pools(db.pool.clone());

    let http_config = HttpConfig {
        live_idle_timeout_secs: 60,
        live_max_duration_secs: 1,
        ..Default::default()
    };
    let mut app =
        make_test_service_with_config(pools, chain_id, broadcaster.clone(), &http_config).await;

    let response = app
        .call(
            Request::builder()
                .method("GET")
                .uri("/query?sql=SELECT%20num%20FROM%20blocks%20LIMIT%201&chainId=1&live=true")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    // Keep sending block updates so idle timeout doesn't fire first
    let bc = broadcaster.clone();
    let sender = tokio::spawn(async move {
        let mut num = 1u64;
        loop {
            bc.send(BlockUpdate {
                chain_id: 1,
                block_num: num,
                block_hash: String::new(),
                tx_count: 0,
                log_count: 0,
                timestamp: 0,
            });
            num += 1;
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    });

    let body = tokio::time::timeout(
        Duration::from_secs(10),
        axum::body::to_bytes(response.into_body(), usize::MAX),
    )
    .await
    .expect("stream should close within max duration")
    .unwrap();

    sender.abort();

    let body_str = std::str::from_utf8(&body).unwrap();
    assert!(
        body_str.contains("Stream duration limit reached"),
        "should close with duration limit error: {body_str}"
    );
}

#[tokio::test]
#[serial(db)]
async fn disconnected_queries_keep_the_permit_until_postgres_drains() {
    use futures::StreamExt;

    let db = TestDb::empty().await;
    db.truncate_all().await;
    let observer = db.pool.get().await.unwrap();
    for (live, per_block) in [(false, false), (true, false), (true, true)] {
        // A session-local view makes an allowed SELECT block during execution,
        // not during prepare. Fast recycling preserves it between checkouts.
        let config = std::env::var("DATABASE_URL").unwrap().parse().unwrap();
        let manager = deadpool_postgres::Manager::new(config, tokio_postgres::NoTls);
        let pool = tidx::db::Pool::builder(manager)
            .max_size(1)
            .build()
            .unwrap();
        let client = pool.get().await.unwrap();
        let pid: i32 = client
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0);
        let slow =
            "CREATE OR REPLACE TEMP VIEW txs AS SELECT 1::bigint AS block_num FROM pg_sleep(1)";
        client
            .batch_execute(if per_block {
                "CREATE TEMP VIEW txs AS SELECT 1::bigint AS block_num"
            } else {
                slow
            })
            .await
            .unwrap();
        drop(client);

        let broadcaster = Arc::new(Broadcaster::new());
        let (pools, chain) = make_pools(pool.clone());
        let http = HttpConfig {
            max_concurrent_queries: 1,
            ..Default::default()
        };
        let mut app = make_test_service_with_config(pools, chain, broadcaster.clone(), &http).await;
        let request = app.call(Request::builder()
            .uri(format!("/query?chainId=1&source=postgres&live={live}&timeout_ms=30000&sql=SELECT%20block_num%20FROM%20txs"))
            .body(Body::empty()).unwrap());
        let mut read = Box::pin(async {
            let mut body = request.await.unwrap().into_body().into_data_stream();
            if per_block {
                let first = body.next().await.unwrap().unwrap();
                assert!(
                    std::str::from_utf8(&first)
                        .unwrap()
                        .contains("event: result")
                );
                pool.get().await.unwrap().batch_execute(slow).await.unwrap();
                broadcaster.send(BlockUpdate {
                    chain_id: chain,
                    block_num: 1,
                    block_hash: String::new(),
                    tx_count: 0,
                    log_count: 0,
                    timestamp: 0,
                });
            }
            body.next().await
        });
        let sleeping = async {
            loop {
                let active: bool = observer.query_one(
                    "SELECT EXISTS(SELECT FROM pg_stat_activity WHERE pid=$1 AND wait_event='PgSleep')", &[&pid]
                ).await.unwrap().get(0);
                if active {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            result = &mut read => panic!("query finished before disconnect: {result:?}"),
            result = tokio::time::timeout(Duration::from_secs(5), sleeping) => result.unwrap(),
        }
        drop(read);
        // This request needs a permit but no checkout. It must remain
        // queued while the abandoned statement finishes on the server.
        let mut next = Box::pin(
            app.call(
                Request::builder()
                    .uri("/query?chainId=2&sql=SELECT%201")
                    .body(Body::empty())
                    .unwrap(),
            ),
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(200), &mut next)
                .await
                .is_err()
        );
        let response = tokio::time::timeout(Duration::from_secs(3), next)
            .await
            .expect("release the permit after the query drains")
            .unwrap();
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let backend: i32 = pool
            .get()
            .await
            .unwrap()
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(backend, pid, "reuse the drained session");
    }
}

#[tokio::test]
#[serial(db)]
async fn result_limit_reuses_the_drained_session() {
    let _db = TestDb::empty().await;
    let pool = tidx::db::connect_pool(&std::env::var("DATABASE_URL").unwrap(), 1)
        .await
        .unwrap();
    async fn pid(pool: &tidx::db::Pool) -> i32 {
        pool.get()
            .await
            .unwrap()
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0)
    }
    let before = pid(&pool).await;
    let (pools, chain) = make_pools(pool.clone());
    let mut app = make_test_service(pools, chain, Arc::new(Broadcaster::new())).await;
    let response = app.call(Request::builder()
        .uri("/query?chainId=1&source=postgres&limit=1&sql=SELECT%201%20UNION%20ALL%20SELECT%202%20LIMIT%202")
        .body(Body::empty()).unwrap()).await.unwrap();
    let body = axum::body::to_bytes(response.into_body(), 4096)
        .await
        .unwrap();
    assert!(
        std::str::from_utf8(&body)
            .unwrap()
            .contains("more than 1 rows"),
        "{body:?}"
    );
    assert_eq!(
        tokio::time::timeout(Duration::from_secs(3), pid(&pool))
            .await
            .unwrap(),
        before
    );
}
