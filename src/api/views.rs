//! Views API for managing ClickHouse materialized views

use axum::{
    Json,
    extract::{ConnectInfo, Path, Query, State},
    http::{HeaderMap, header::ORIGIN},
};
use serde::{Deserialize, Serialize};
use sqlparser::dialect::ClickHouseDialect;
use std::net::{IpAddr, SocketAddr};

use super::{ADMIN_MUTATION_HEADER, ApiError, AppState, TrustedNetworks};
use crate::clickhouse::QueryResult;
use crate::query::{
    EventSignature, apply_event_signature_ctes_clickhouse, convert_timestamp_literals_clickhouse,
    trim_statement_delimiters, validate_clickhouse_query,
};

/// Prepare a view's SELECT body once, the way a ClickHouse query is prepared
/// (timestamp literals, then event CTEs), so the table, the materialized view
/// and the backfill all run the same body rather than each wrapper being
/// converted on its own.
fn prepare_view_sql(sql: &str, signature: Option<&str>) -> Result<String, ApiError> {
    let signatures: Vec<&str> = signature.into_iter().collect();
    let sql = convert_timestamp_literals_clickhouse(sql, &signatures);
    let sql = if signatures.is_empty() {
        sql
    } else {
        apply_event_signature_ctes_clickhouse(&sql, &signatures)
            .map_err(|e| ApiError::BadRequest(format!("Invalid view SQL: {e}")))?
    };
    validate_clickhouse_query(&sql)
        .map_err(|e| ApiError::BadRequest(format!("Unsafe view SQL: {e}")))?;
    // The validator accepts `;` around the statement, but the body is embedded
    // in larger statements below.
    let sql = trim_statement_delimiters(&sql, &ClickHouseDialect {})
        .map_err(|e| ApiError::BadRequest(format!("Invalid view SQL: {e}")))?;
    Ok(sql.to_string())
}

/// The statement that creates a view's target table with the schema of `sql`
/// and no rows.
///
/// The body is a subquery because a `LIMIT 0` appended to it would bind to the
/// last arm of a `UNION ALL` only, filling the table with the other arms that
/// the backfill then inserts again.
fn create_view_table_sql(
    database: &str,
    table: &str,
    engine: &str,
    order_by: &str,
    sql: &str,
) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {database}.{table} ENGINE = {engine} ORDER BY ({order_by}) AS SELECT * FROM (\n{sql}\n) LIMIT 0"
    )
}

fn require_admin_mutation(
    headers: &HeaderMap,
    state: &AppState,
    addr: &SocketAddr,
) -> Result<(), ApiError> {
    // Browsers attach `Origin` to every request that is not a plain GET or
    // HEAD, same-origin ones included, and page scripts cannot remove it. A
    // browser on an admin host reaching this API through DNS rebinding is
    // same-origin and can set the admin header, so refuse any request that
    // carries one. The CLI and curl send none.
    if headers.contains_key(ORIGIN) {
        return Err(ApiError::Forbidden(
            "Mutations are not allowed from browser origins".to_string(),
        ));
    }

    // One read of the configuration, so a hot reload cannot mix two lists
    // within a single request.
    let networks = state
        .trusted_networks
        .read()
        .map_err(|_| ApiError::Forbidden("Mutations only allowed from trusted IPs".to_string()))?;
    if !admin_client_ip(headers, &networks, addr).is_some_and(|ip| networks.is_admin(&ip)) {
        return Err(ApiError::Forbidden(
            "Mutations only allowed from trusted IPs".to_string(),
        ));
    }

    if headers
        .get(ADMIN_MUTATION_HEADER)
        .and_then(|value| value.to_str().ok())
        != Some("1")
    {
        return Err(ApiError::Forbidden(
            "Missing admin mutation header".to_string(),
        ));
    }

    Ok(())
}

/// Headers through which a proxy names the client it relays for.
const FORWARDING_HEADERS: [&str; 3] = ["x-forwarded-for", "x-real-ip", "forwarded"];

/// Resolve the client IP for admin checks.
///
/// A peer that is not a trusted proxy is the client, unless it sends any
/// forwarding header. For a trusted proxy peer only `X-Forwarded-For` is
/// consulted; `X-Real-IP` is never read, because which of the two a given proxy
/// writes is not something the caller may choose.
///
/// Returns `None` when the client cannot be determined, so callers fail closed:
/// a peer outside `trusted_proxies` that forwards a client, or a trusted proxy
/// with a missing or malformed header or a chain made only of proxies.
fn admin_client_ip(
    headers: &HeaderMap,
    networks: &TrustedNetworks,
    addr: &SocketAddr,
) -> Option<IpAddr> {
    let peer_ip = addr.ip();
    if networks.is_proxy(&peer_ip) {
        return forwarded_client_ip(headers, networks);
    }

    // A peer that forwards a client is a proxy missing from `trusted_proxies`.
    // Taking it as the client would let every caller it relays pass as the
    // proxy, often loopback and so an admin. The CLI and curl send none.
    if FORWARDING_HEADERS
        .iter()
        .any(|name| headers.contains_key(*name))
    {
        return None;
    }
    Some(peer_ip)
}

/// Resolve the client IP from `X-Forwarded-For`.
///
/// Proxies append the address they accepted the connection from, so only the
/// rightmost entries are trustworthy: the rightmost one was written by the
/// trusted proxy we are talking to, the one left of it by the next trusted hop,
/// and so on. Walk the chain from the right, skip trusted proxies, and treat the
/// first hop that is not a trusted proxy as the client. Any malformed entry
/// before that point, or a chain with no such hop, makes the client unresolvable.
fn forwarded_client_ip(headers: &HeaderMap, networks: &TrustedNetworks) -> Option<IpAddr> {
    let mut hops = Vec::new();
    for value in headers.get_all("x-forwarded-for") {
        hops.extend(value.to_str().ok()?.split(',').map(str::trim));
    }

    for hop in hops.into_iter().rev() {
        let ip: IpAddr = hop.parse().ok()?;
        if !networks.is_proxy(&ip) {
            return Some(ip);
        }
    }
    None
}

/// View names start with an ASCII letter and contain up to 64 letters, digits or underscores.
pub fn is_valid_view_name(name: &str) -> bool {
    is_valid_identifier(name)
}

/// Validate that a string is a safe SQL identifier.
/// Allows `[a-zA-Z_][a-zA-Z0-9_]{0,63}`.
fn is_valid_identifier(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 64
        && name.chars().next().is_some_and(|c| c.is_ascii_alphabetic())
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

/// Allowed ClickHouse table engines for materialized views.
const ALLOWED_ENGINES: &[&str] = &[
    "SummingMergeTree()",
    "AggregatingMergeTree()",
    "ReplacingMergeTree()",
    "MergeTree()",
];

#[derive(Deserialize)]
pub struct ChainQuery {
    #[serde(alias = "chain_id")]
    #[serde(rename = "chainId")]
    chain_id: u64,
}

#[derive(Serialize)]
pub struct ColumnInfo {
    name: String,
    #[serde(rename = "type")]
    col_type: String,
}

#[derive(Serialize)]
pub struct ViewInfo {
    database: String,
    engine: String,
    name: String,
    columns: Vec<ColumnInfo>,
}

#[derive(Serialize)]
pub struct ListViewsResponse {
    ok: bool,
    views: Vec<ViewInfo>,
}

/// GET /views?chainId=42431 - List all views
pub async fn list_views(
    State(state): State<AppState>,
    Query(params): Query<ChainQuery>,
) -> Result<Json<ListViewsResponse>, ApiError> {
    let clickhouse = state
        .get_clickhouse(Some(params.chain_id))
        .await
        .ok_or_else(|| {
            ApiError::BadRequest(format!(
                "ClickHouse not configured for chain_id: {}",
                params.chain_id
            ))
        })?;

    let database = format!("analytics_{}", params.chain_id);

    // Query system.tables for views in analytics database
    let sql = format!(
        "SELECT name, engine FROM system.tables WHERE database = '{}' AND engine IN ('View', 'MaterializedView') ORDER BY name",
        database
    );

    let result = clickhouse
        .query(&sql, &[])
        .await
        .map_err(|e| ApiError::QueryError(e.to_string()))?;

    let mut views = Vec::new();
    for row in &result.rows {
        let name = row
            .first()
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let engine = row
            .get(1)
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();

        // Get columns for this view
        let columns_sql = format!(
            "SELECT name, type FROM system.columns WHERE database = '{}' AND table = '{}' ORDER BY position",
            database, name
        );
        let columns_result = clickhouse
            .query(&columns_sql, &[])
            .await
            .map_err(|e| ApiError::QueryError(e.to_string()))?;

        let columns: Vec<ColumnInfo> = columns_result
            .rows
            .iter()
            .map(|col_row| ColumnInfo {
                name: col_row
                    .first()
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
                col_type: col_row
                    .get(1)
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string(),
            })
            .collect();

        views.push(ViewInfo {
            name,
            engine,
            database: database.clone(),
            columns,
        });
    }

    Ok(Json(ListViewsResponse { ok: true, views }))
}

#[derive(Deserialize)]
pub struct CreateViewRequest {
    #[serde(alias = "chain_id")]
    #[serde(rename = "chainId")]
    chain_id: u64,
    #[serde(default = "default_engine")]
    engine: String,
    name: String,
    #[serde(rename = "orderBy")]
    order_by: Vec<String>,
    /// Optional event signature for automatic CTE generation and decoding.
    /// E.g., "Transfer(address indexed from, address indexed to, uint256 value)"
    signature: Option<String>,
    sql: String,
}

fn default_engine() -> String {
    "SummingMergeTree()".to_string()
}

#[derive(Serialize)]
pub struct CreateViewResponse {
    backfill_rows: u64,
    ok: bool,
    view: ViewInfo,
}

/// POST /views - Create a materialized view (trusted IP required)
pub async fn create_view(
    State(state): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Json(req): Json<CreateViewRequest>,
) -> Result<Json<CreateViewResponse>, ApiError> {
    require_admin_mutation(&headers, &state, &addr)?;

    // Validate view name
    if !is_valid_view_name(&req.name) {
        return Err(ApiError::BadRequest(
            "Invalid view name: must be alphanumeric with underscores".to_string(),
        ));
    }

    // Validate order_by columns are safe identifiers
    if req.order_by.is_empty() {
        return Err(ApiError::BadRequest("orderBy is required".to_string()));
    }
    for col in &req.order_by {
        if !is_valid_identifier(col) {
            return Err(ApiError::BadRequest(format!(
                "Invalid orderBy column '{col}': must be alphanumeric with underscores"
            )));
        }
    }

    // Validate engine is an allowed ClickHouse engine
    if !ALLOWED_ENGINES.contains(&req.engine.as_str()) {
        return Err(ApiError::BadRequest(format!(
            "Invalid engine '{}': must be one of {:?}",
            req.engine, ALLOWED_ENGINES
        )));
    }

    // Parse signature if provided
    let signature = if let Some(ref sig_str) = req.signature {
        Some(
            EventSignature::parse(sig_str)
                .map_err(|e| ApiError::BadRequest(format!("Invalid signature: {}", e)))?,
        )
    } else {
        None
    };

    let clickhouse = state
        .get_clickhouse(Some(req.chain_id))
        .await
        .ok_or_else(|| {
            ApiError::BadRequest(format!(
                "ClickHouse not configured for chain_id: {}",
                req.chain_id
            ))
        })?;

    let database = format!("analytics_{}", req.chain_id);
    let table_name = &req.name;
    let mv_name = format!("{}_mv", req.name);
    let order_by = req.order_by.join(", ");

    // If signature provided, generate event CTEs and merge them with any user CTEs.
    let sql = prepare_view_sql(
        &req.sql,
        signature
            .is_some()
            .then(|| req.signature.as_deref().expect("signature parsed above")),
    )?;

    // 1. Ensure database exists
    let create_db = format!("CREATE DATABASE IF NOT EXISTS {}", database);
    clickhouse
        .query(&create_db, &[])
        .await
        .map_err(|e| ApiError::QueryError(format!("Failed to create database: {}", e)))?;

    // 2. Create target table (infer schema from SELECT ... LIMIT 0)
    let create_table = create_view_table_sql(&database, table_name, &req.engine, &order_by, &sql);
    clickhouse
        .execute_prepared(&create_table)
        .await
        .map_err(|e| ApiError::QueryError(format!("Failed to create table: {}", e)))?;

    // 3. Create materialized view
    let create_mv = format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS {}.{} TO {}.{} AS {}",
        database, mv_name, database, table_name, sql
    );
    clickhouse
        .execute_prepared(&create_mv)
        .await
        .map_err(|e| ApiError::QueryError(format!("Failed to create materialized view: {}", e)))?;

    // 4. Backfill existing data
    let backfill = format!("INSERT INTO {}.{} {}", database, table_name, sql);
    clickhouse
        .execute_prepared(&backfill)
        .await
        .map_err(|e| ApiError::QueryError(format!("Failed to backfill: {}", e)))?;

    // 5. Get row count
    let count_sql = format!("SELECT count() FROM {}.{}", database, table_name);
    let count_result = clickhouse
        .query(&count_sql, &[])
        .await
        .map_err(|e| ApiError::QueryError(format!("Failed to get count: {}", e)))?;

    let backfill_rows = count_value(&count_result);

    Ok(Json(CreateViewResponse {
        ok: true,
        view: ViewInfo {
            name: table_name.clone(),
            engine: "MaterializedView".to_string(),
            database,
            columns: vec![],
        },
        backfill_rows,
    }))
}

#[derive(Serialize)]
pub struct DeleteViewResponse {
    deleted: Vec<String>,
    ok: bool,
}

/// DELETE /views/{name}?chainId=42431 - Delete a view (trusted IP required)
pub async fn delete_view(
    State(state): State<AppState>,
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    headers: HeaderMap,
    Path(name): Path<String>,
    Query(params): Query<ChainQuery>,
) -> Result<Json<DeleteViewResponse>, ApiError> {
    require_admin_mutation(&headers, &state, &addr)?;

    // Validate view name
    if !is_valid_view_name(&name) {
        return Err(ApiError::BadRequest("Invalid view name".to_string()));
    }

    let clickhouse = state
        .get_clickhouse(Some(params.chain_id))
        .await
        .ok_or_else(|| {
            ApiError::BadRequest(format!(
                "ClickHouse not configured for chain_id: {}",
                params.chain_id
            ))
        })?;

    let database = format!("analytics_{}", params.chain_id);
    let mv_name = format!("{}_mv", name);
    let mut deleted = Vec::new();

    // Drop MV first
    let drop_mv = format!("DROP VIEW IF EXISTS {}.{}", database, mv_name);
    if clickhouse.query(&drop_mv, &[]).await.is_ok() {
        deleted.push(mv_name);
    }

    // Drop target table
    let drop_table = format!("DROP TABLE IF EXISTS {}.{}", database, name);
    if clickhouse.query(&drop_table, &[]).await.is_ok() {
        deleted.push(name);
    }

    Ok(Json(DeleteViewResponse { ok: true, deleted }))
}

#[derive(Serialize)]
pub struct GetViewResponse {
    definition: String,
    ok: bool,
    row_count: u64,
    view: ViewInfo,
}

/// GET /views/{name}?chainId=42431 - Get view details
pub async fn get_view(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Query(params): Query<ChainQuery>,
) -> Result<Json<GetViewResponse>, ApiError> {
    if !is_valid_view_name(&name) {
        return Err(ApiError::BadRequest("Invalid view name".to_string()));
    }

    let clickhouse = state
        .get_clickhouse(Some(params.chain_id))
        .await
        .ok_or_else(|| {
            ApiError::BadRequest(format!(
                "ClickHouse not configured for chain_id: {}",
                params.chain_id
            ))
        })?;

    let database = format!("analytics_{}", params.chain_id);

    // Get view definition
    let sql = format!(
        "SELECT engine, create_table_query FROM system.tables WHERE database = '{}' AND name = '{}'",
        database, name
    );
    let result = clickhouse
        .query(&sql, &[])
        .await
        .map_err(|e| ApiError::QueryError(e.to_string()))?;

    if result.rows.is_empty() {
        return Err(ApiError::NotFound(format!("View '{}' not found", name)));
    }

    let row = &result.rows[0];
    let engine = row
        .first()
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();
    let definition = row
        .get(1)
        .and_then(|v| v.as_str())
        .unwrap_or("")
        .to_string();

    // Get row count
    let count_sql = format!("SELECT count() FROM {}.{}", database, name);
    let row_count = clickhouse
        .query(&count_sql, &[])
        .await
        .map_or(0, |result| count_value(&result));

    Ok(Json(GetViewResponse {
        ok: true,
        view: ViewInfo {
            name,
            engine,
            database,
            columns: vec![],
        },
        definition,
        row_count,
    }))
}

/// Value of a `SELECT count()` result, or 0 without one. ClickHouse sends the
/// UInt64 as a JSON number or a quoted string, depending on
/// `output_format_json_quote_64bit_integers`.
fn count_value(result: &QueryResult) -> u64 {
    result
        .rows
        .first()
        .and_then(|row| row.first())
        .and_then(|value| value.as_u64().or_else(|| value.as_str()?.parse().ok()))
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::broadcast::Broadcaster;
    use insta::assert_snapshot;
    use std::collections::HashMap;
    use std::net::IpAddr;
    use std::sync::{Arc, RwLock as StdRwLock};
    use tokio::sync::{RwLock, Semaphore};

    #[test]
    fn view_sql_is_prepared_once_for_every_wrapper() {
        let body = "SELECT '2026-07-09T03:30:42+00:00' AS label, count() AS n FROM blocks WHERE timestamp > '2026-07-09T03:30:42+00:00'";
        let sql = prepare_view_sql(body, None).unwrap();
        assert_eq!(
            sql,
            "SELECT '2026-07-09T03:30:42+00:00' AS label, count() AS n FROM blocks WHERE timestamp > '2026-07-09 03:30:42'"
        );
        assert!(prepare_view_sql(&format!("{body}{}", " ".repeat(70_000)), None).is_err());
    }

    #[test]
    fn view_sql_cuts_statement_delimiters() {
        assert_eq!(
            prepare_view_sql("SELECT num FROM blocks ;; ", None).unwrap(),
            "SELECT num FROM blocks"
        );
    }

    #[test]
    fn view_table_limit_covers_every_set_operation_arm() {
        assert_eq!(
            create_view_table_sql(
                "analytics_1",
                "v",
                "MergeTree()",
                "num",
                "SELECT num FROM blocks UNION ALL SELECT num FROM txs",
            ),
            "CREATE TABLE IF NOT EXISTS analytics_1.v ENGINE = MergeTree() ORDER BY (num) AS SELECT * FROM (\nSELECT num FROM blocks UNION ALL SELECT num FROM txs\n) LIMIT 0"
        );
    }

    #[test]
    fn test_valid_view_name() {
        assert!(is_valid_view_name("token_balances"));
        assert!(is_valid_view_name("my_view_123"));
        assert!(is_valid_view_name("View1"));

        assert!(!is_valid_view_name(""));
        assert!(!is_valid_view_name("123view")); // Starts with number
        assert!(!is_valid_view_name("my-view")); // Has hyphen
        assert!(!is_valid_view_name("my view")); // Has space
    }

    #[test]
    fn test_count_value_accepts_both_integer_quoting_settings() {
        for count in ["3", r#""3""#] {
            let body =
                format!(r#"{{"meta":[{{"name":"count()","type":"UInt64"}}],"data":[[{count}]]}}"#);
            let result = crate::clickhouse::parse_query_response(&body).unwrap();
            assert_eq!(count_value(&result), 3, "{body}");
        }
    }

    fn cidrs(cidrs: &[&str]) -> Vec<(IpAddr, u8)> {
        let cidrs: Vec<String> = cidrs.iter().map(|cidr| cidr.to_string()).collect();
        crate::api::parse_cidrs(&cidrs).unwrap()
    }

    fn test_state(admins: &[&str], proxies: &[&str]) -> AppState {
        AppState {
            pools: Arc::new(RwLock::new(HashMap::new())),
            default_chain_id: 0,
            broadcaster: Arc::new(Broadcaster::new()),
            clickhouse_configs: Arc::new(RwLock::new(HashMap::new())),
            clickhouse_engines: Arc::new(RwLock::new(HashMap::new())),
            trusted_networks: Arc::new(StdRwLock::new(TrustedNetworks {
                admins: cidrs(admins),
                proxies: cidrs(proxies),
            })),
            query_permits: Arc::new(Semaphore::new(1)),
            max_live_connections: 20,
            live_idle_timeout: std::time::Duration::from_secs(300),
            live_max_duration: std::time::Duration::from_secs(3600),
        }
    }

    /// Admin headers plus the given extra header lines; repeated names are
    /// appended as separate lines.
    fn admin_headers(extra: &[(&'static str, &str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(ADMIN_MUTATION_HEADER, "1".parse().unwrap());
        for (name, value) in extra {
            headers.append(*name, value.parse().unwrap());
        }
        headers
    }

    /// Whether a mutation from `peer` with `headers` passes the admin gate.
    fn allowed(state: &AppState, peer: &str, headers: &HeaderMap) -> bool {
        let addr = SocketAddr::new(peer.parse().unwrap(), 8080);
        require_admin_mutation(headers, state, &addr).is_ok()
    }

    #[test]
    fn test_requires_admin_mutation_header() {
        let state = test_state(&["127.0.0.1/32"], &[]);
        assert!(!allowed(&state, "127.0.0.1", &HeaderMap::new()));
    }

    #[test]
    fn test_accepts_admin_mutation_header_from_trusted_ip() {
        let state = test_state(&["127.0.0.1/32"], &[]);
        assert!(allowed(&state, "127.0.0.1", &admin_headers(&[])));
    }

    #[test]
    fn test_rejects_origin_header_from_trusted_ip() {
        let state = test_state(&["127.0.0.1/32"], &[]);
        for origin in ["http://127.0.0.1:8080", "http://rebound.example", "null"] {
            let headers = admin_headers(&[("origin", origin)]);
            let addr = SocketAddr::new("127.0.0.1".parse().unwrap(), 8080);
            let err = require_admin_mutation(&headers, &state, &addr).unwrap_err();
            assert!(
                matches!(&err, ApiError::Forbidden(msg) if msg == "Mutations are not allowed from browser origins"),
                "origin {origin:?}: {err}"
            );
        }
    }

    #[test]
    fn test_rejects_forwarding_headers_from_unlisted_proxy() {
        // A same-host proxy that is not in `trusted_proxies` connects from
        // loopback, an admin; the callers it relays must not pass as it.
        let state = test_state(&["127.0.0.1/32"], &[]);
        for (name, value) in [
            ("x-forwarded-for", "203.0.113.10"),
            ("x-forwarded-for", "127.0.0.1"),
            ("x-real-ip", "203.0.113.10"),
            ("forwarded", "for=203.0.113.10"),
        ] {
            let headers = admin_headers(&[(name, value)]);
            assert!(!allowed(&state, "127.0.0.1", &headers), "{name}: {value}");
        }

        let headers = admin_headers(&[("x-forwarded-for", "127.0.0.1")]);
        assert!(!allowed(&state, "203.0.113.10", &headers));
    }

    #[test]
    fn test_ignores_forwarded_headers_from_untrusted_peer() {
        let state = test_state(&["127.0.0.1/32"], &["10.0.0.0/8"]);
        let headers = admin_headers(&[("x-forwarded-for", "127.0.0.1")]);
        assert!(!allowed(&state, "203.0.113.10", &headers));
    }

    #[test]
    fn test_rejects_untrusted_forwarded_client_from_trusted_proxy() {
        let state = test_state(&["100.64.0.0/10"], &["127.0.0.1/32"]);
        let headers = admin_headers(&[("x-forwarded-for", "203.0.113.10")]);
        assert!(!allowed(&state, "127.0.0.1", &headers));
    }

    #[test]
    fn test_accepts_trusted_forwarded_client_from_trusted_proxy() {
        let state = test_state(&["100.64.0.0/10"], &["127.0.0.1/32"]);
        let headers = admin_headers(&[("x-forwarded-for", "100.64.12.34")]);
        assert!(allowed(&state, "127.0.0.1", &headers));
    }

    #[test]
    fn test_rejects_spoofed_forwarded_chain_from_trusted_proxy() {
        // An appending proxy turns a client-supplied "127.0.0.1" into
        // "127.0.0.1, <client>"; the leftmost entry must not be trusted.
        let state = test_state(&["127.0.0.1/32"], &["127.0.0.1/32"]);
        let headers = admin_headers(&[("x-forwarded-for", "127.0.0.1, 203.0.113.10")]);
        assert!(!allowed(&state, "127.0.0.1", &headers));
    }

    #[test]
    fn test_rejects_spoofed_forwarded_chain_across_multiple_headers() {
        let state = test_state(&["127.0.0.1/32"], &["127.0.0.1/32"]);
        let headers = admin_headers(&[
            ("x-forwarded-for", "127.0.0.1"),
            ("x-forwarded-for", "203.0.113.10"),
        ]);
        assert!(!allowed(&state, "127.0.0.1", &headers));
    }

    #[test]
    fn test_multi_hop_proxies_resolve_to_first_non_proxy_hop() {
        let state = test_state(&["100.64.0.0/10"], &["127.0.0.1/32", "10.0.0.0/8"]);

        let headers = admin_headers(&[("x-forwarded-for", "100.64.12.34, 10.0.0.2")]);
        assert!(allowed(&state, "127.0.0.1", &headers));

        // Entries left of the first non-proxy hop are client-supplied.
        let headers = admin_headers(&[("x-forwarded-for", "100.64.12.34, 203.0.113.10, 10.0.0.2")]);
        assert!(!allowed(&state, "127.0.0.1", &headers));

        let headers = admin_headers(&[("x-forwarded-for", "203.0.113.10, 100.64.12.34, 10.0.0.2")]);
        assert!(allowed(&state, "127.0.0.1", &headers));
    }

    #[test]
    fn test_rejects_trusted_proxy_without_forwarded_for() {
        // Even a proxy listed as an admin is rejected without a client to
        // resolve, so a proxy that forwards no header cannot make every caller
        // look like the proxy.
        let state = test_state(&["127.0.0.1/32", "100.64.0.0/10"], &["127.0.0.1/32"]);
        assert!(!allowed(&state, "127.0.0.1", &admin_headers(&[])));
    }

    #[test]
    fn test_rejects_forwarded_chain_of_only_proxies() {
        let state = test_state(&["127.0.0.1/32"], &["127.0.0.1/32", "10.0.0.0/8"]);
        let headers = admin_headers(&[("x-forwarded-for", "10.0.0.2, 127.0.0.1")]);
        assert!(!allowed(&state, "127.0.0.1", &headers));
    }

    #[test]
    fn test_proxy_membership_does_not_grant_admin() {
        let state = test_state(&["100.64.0.0/10"], &["10.0.0.0/8"]);
        // The proxy itself, without a forwarded client.
        assert!(!allowed(&state, "10.0.0.5", &admin_headers(&[])));
        // A proxy-only address cannot vouch for itself as the client either.
        let headers = admin_headers(&[("x-forwarded-for", "10.0.0.9")]);
        assert!(!allowed(&state, "10.0.0.5", &headers));
    }

    #[test]
    fn test_rejects_malformed_forwarded_header_from_trusted_proxy() {
        let state = test_state(&["127.0.0.1/32"], &["127.0.0.1/32"]);
        for value in [
            "not-an-ip",
            "",
            "not-an-ip, 203.0.113.10",
            "127.0.0.1, not-an-ip",
        ] {
            let headers = admin_headers(&[("x-forwarded-for", value)]);
            assert!(
                !allowed(&state, "127.0.0.1", &headers),
                "x-forwarded-for {value:?} should be rejected"
            );
        }
    }

    #[test]
    fn test_real_ip_is_ignored() {
        let state = test_state(&["100.64.0.0/10"], &["127.0.0.1/32"]);

        // Alone, it cannot name the client.
        let headers = admin_headers(&[("x-real-ip", "100.64.12.34")]);
        assert!(!allowed(&state, "127.0.0.1", &headers));

        // It cannot rescue an untrusted forwarded client.
        let headers = admin_headers(&[
            ("x-forwarded-for", "203.0.113.10"),
            ("x-real-ip", "100.64.12.34"),
        ]);
        assert!(!allowed(&state, "127.0.0.1", &headers));

        // Nor does a malformed or untrusted value veto a trusted forwarded client.
        for value in ["203.0.113.10", "not-an-ip"] {
            let headers =
                admin_headers(&[("x-forwarded-for", "100.64.12.34"), ("x-real-ip", value)]);
            assert!(
                allowed(&state, "127.0.0.1", &headers),
                "x-real-ip {value:?}"
            );
        }

        // And it cannot name the client of a peer that is not a proxy.
        let state = test_state(&["127.0.0.1/32"], &[]);
        let headers = admin_headers(&[("x-real-ip", "127.0.0.1")]);
        assert!(!allowed(&state, "203.0.113.10", &headers));
    }

    #[test]
    fn test_ipv4_mapped_addresses_match_ipv4_entries() {
        // A dual-stack listener reports IPv4 peers in mapped form.
        let state = test_state(&["127.0.0.1/32", "100.64.0.0/10"], &["10.0.0.0/8"]);
        assert!(allowed(&state, "::ffff:127.0.0.1", &admin_headers(&[])));
        let headers = admin_headers(&[("x-forwarded-for", "::ffff:100.64.12.34")]);
        assert!(allowed(&state, "::ffff:10.0.0.2", &headers));
        let headers = admin_headers(&[("x-forwarded-for", "203.0.113.10")]);
        assert!(!allowed(&state, "::ffff:10.0.0.2", &headers));
    }

    #[test]
    fn test_mapped_trusted_proxy_is_skipped_in_ipv4_form() {
        // A proxy listed in mapped form must still be skipped when the chain
        // names it in IPv4 form, or the walk stops at it and its loopback
        // address passes as the admin client.
        let state = test_state(
            &["127.0.0.1/32", "::1/128"],
            &["::ffff:127.0.0.1/128", "10.0.0.0/8"],
        );
        let headers = admin_headers(&[("x-forwarded-for", "203.0.113.10, 127.0.0.1")]);
        assert!(!allowed(&state, "10.0.0.2", &headers));

        // And a mapped admin entry admits the IPv4 form.
        let state = test_state(&["::ffff:100.64.0.0/106"], &["10.0.0.0/8"]);
        let headers = admin_headers(&[("x-forwarded-for", "100.64.12.34")]);
        assert!(allowed(&state, "10.0.0.2", &headers));
    }

    #[test]
    fn test_wide_ipv6_entries_cover_ipv4_in_both_forms() {
        // An IPv6 network wider than /96 holds IPv4 addresses in mapped form, so
        // it matches them however the peer or the chain spells them.
        let state = test_state(&["::/80"], &[]);
        assert!(allowed(&state, "::ffff:127.0.0.1", &admin_headers(&[])));
        assert!(allowed(&state, "127.0.0.1", &admin_headers(&[])));

        let state = test_state(&["fd00::/8"], &["::ffff:0.0.0.0/80"]);
        let headers = admin_headers(&[("x-forwarded-for", "fd00::5")]);
        assert!(allowed(&state, "::ffff:10.0.0.2", &headers));
        assert!(allowed(&state, "10.0.0.2", &headers));

        // A proxy hop written in IPv4 form is skipped too, or a listed proxy's
        // loopback address would pass as the admin client.
        let state = test_state(&["127.0.0.1/32"], &["::ffff:0.0.0.0/80"]);
        let headers = admin_headers(&[("x-forwarded-for", "203.0.113.10, 127.0.0.1")]);
        assert!(!allowed(&state, "::ffff:10.0.0.2", &headers));
    }

    // ========================================================================
    // Helper to generate full SQL from signature + user query
    // ========================================================================

    fn generate_view_sql(signature: &str, user_sql: &str) -> String {
        apply_event_signature_ctes_clickhouse(user_sql, &[signature]).unwrap()
    }

    /// Generate runtime SQL (what actually gets executed against ClickHouse)
    fn generate_runtime_sql(signature: &str, user_sql: &str) -> String {
        generate_view_sql(signature, user_sql)
    }

    // ========================================================================
    // Snapshot Tests for CTE Generation
    // ========================================================================

    // ========================================================================
    // CTE Snapshot Tests
    // ========================================================================

    #[test]
    fn test_cte_transfer() {
        let sql = generate_view_sql(
            "Transfer(address indexed from, address indexed to, uint256 value)",
            r#"SELECT "to", SUM("value") as total FROM Transfer GROUP BY "to""#,
        );
        assert_snapshot!(sql);
    }

    #[test]
    fn test_cte_swap() {
        let sql = generate_view_sql(
            "Swap(address indexed sender, uint256 amount0In, uint256 amount1In, uint256 amount0Out, uint256 amount1Out, address indexed to)",
            r#"SELECT address, "sender", "amount0In" FROM Swap LIMIT 10"#,
        );
        assert_snapshot!(sql);
    }

    #[test]
    fn test_cte_bool_param() {
        let sig = EventSignature::parse("Paused(bool paused)").unwrap();
        assert_snapshot!(sig.to_cte_sql_clickhouse());
    }

    #[test]
    fn test_cte_bytes32_indexed() {
        let sig = EventSignature::parse(
            "RoleGranted(bytes32 indexed role, address indexed account, address indexed sender)",
        )
        .unwrap();
        assert_snapshot!(sig.to_cte_sql_clickhouse());
    }

    #[test]
    fn test_cte_int256() {
        let sig = EventSignature::parse("PriceUpdate(int256 price)").unwrap();
        assert_snapshot!(sig.to_cte_sql_clickhouse());
    }

    #[test]
    fn test_cte_approval() {
        let sig = EventSignature::parse(
            "Approval(address indexed owner, address indexed spender, uint256 value)",
        )
        .unwrap();
        assert_snapshot!(sig.to_cte_sql_clickhouse());
    }

    #[test]
    fn test_cte_unnamed_params() {
        let sig =
            EventSignature::parse("Transfer(address indexed, address indexed, uint256)").unwrap();
        assert_snapshot!(sig.to_cte_sql_clickhouse());
    }

    #[test]
    fn test_cte_deposit() {
        let sig = EventSignature::parse("Deposit(address indexed dst, uint256 wad)").unwrap();
        assert_snapshot!(sig.to_cte_sql_clickhouse());
    }

    // ========================================================================
    // Predicate Pushdown Snapshot Tests
    // ========================================================================

    #[test]
    fn test_pushdown_single_address() {
        let sql = generate_view_sql(
            "Transfer(address indexed from, address indexed to, uint256 value)",
            r#"SELECT "value" FROM Transfer WHERE "from" = '0xdAC17F958D2ee523a2206206994597C13D831ec7'"#,
        );
        assert_snapshot!(sql);
    }

    #[test]
    fn test_pushdown_multiple_addresses() {
        let sql = generate_view_sql(
            "Transfer(address indexed from, address indexed to, uint256 value)",
            r#"SELECT "value" FROM Transfer WHERE "from" = '0xdAC17F958D2ee523a2206206994597C13D831ec7' AND "to" = '0xa726a1CD723409074DF9108A2187cfA19899aCF8'"#,
        );
        assert_snapshot!(sql);
    }

    #[test]
    fn test_pushdown_non_indexed_unchanged() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();
        let user_sql = r#"SELECT * FROM Transfer WHERE "value" > 1000000"#;
        let rewritten = sig.rewrite_filters_for_pushdown(user_sql);
        assert_eq!(user_sql, rewritten); // Should be unchanged
    }

    #[test]
    fn test_pushdown_invalid_address_unchanged() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();
        let user_sql = r#"SELECT * FROM Transfer WHERE "from" = '0xabc'"#;
        let rewritten = sig.rewrite_filters_for_pushdown(user_sql);
        assert_eq!(user_sql, rewritten); // Should be unchanged
    }

    // ========================================================================
    // Runtime SQL Format Tests (verifies 0x -> \x conversion)
    // ========================================================================

    #[test]
    fn test_runtime_sql_with_pushdown() {
        let sql = generate_runtime_sql(
            "Transfer(address indexed from, address indexed to, uint256 value)",
            r#"SELECT "value" FROM Transfer WHERE "from" = '0xdAC17F958D2ee523a2206206994597C13D831ec7'"#,
        );
        assert_snapshot!(sql);
    }

    #[test]
    fn test_runtime_sql_simple_query() {
        let sql = generate_runtime_sql(
            "Transfer(address indexed from, address indexed to, uint256 value)",
            r#"SELECT * FROM Transfer LIMIT 1"#,
        );
        assert_snapshot!(sql);
    }

    #[test]
    fn test_runtime_sql_merges_user_cte() {
        let sql = generate_runtime_sql(
            "Transfer(address indexed from, address indexed to, uint256 value)",
            r#"WITH filtered AS (SELECT * FROM transfer WHERE block_num > 1) SELECT * FROM filtered"#,
        );

        assert!(sql.starts_with("WITH Transfer AS ("));
        assert!(sql.contains("), filtered AS ("));
        assert_eq!(sql.matches("WITH ").count(), 1);
        assert!(validate_clickhouse_query(&sql).is_ok(), "got: {sql}");
    }

    // ========================================================================
    // Signature Parse Error Tests
    // ========================================================================

    #[test]
    fn test_signature_parse_errors() {
        assert!(EventSignature::parse("Transfer(address indexed from").is_err());
        assert!(EventSignature::parse("(address from)").is_err());
        assert!(EventSignature::parse("Transfer(invalid_type from)").is_err());
    }

    // ========================================================================
    // Complex Real-World View Snapshot Tests
    // ========================================================================

    #[test]
    fn test_view_token_holders() {
        let sql = generate_view_sql(
            "Transfer(address indexed from, address indexed to, uint256 value)",
            r#"SELECT 
                address as token,
                holder,
                SUM(delta) as balance
            FROM (
                SELECT address, "to" as holder, CAST("value" AS Int256) as delta FROM Transfer
                UNION ALL
                SELECT address, "from" as holder, -CAST("value" AS Int256) as delta FROM Transfer
            )
            GROUP BY token, holder
            HAVING balance > 0"#,
        );
        assert_snapshot!(sql);
    }

    #[test]
    fn test_view_token_supply() {
        let sql = generate_view_sql(
            "Transfer(address indexed from, address indexed to, uint256 value)",
            r#"SELECT 
                address as token,
                SUM(CASE 
                    WHEN "from" = '0x0000000000000000000000000000000000000000' THEN CAST("value" AS Int256)
                    WHEN "to" = '0x0000000000000000000000000000000000000000' THEN -CAST("value" AS Int256)
                    ELSE 0
                END) as supply
            FROM Transfer
            GROUP BY token"#,
        );
        assert_snapshot!(sql);
    }

    #[test]
    fn test_view_transfer_counts() {
        let sql = generate_view_sql(
            "Transfer(address indexed from, address indexed to, uint256 value)",
            r#"SELECT 
                addr,
                SUM(sent) as total_sent,
                SUM(received) as total_received
            FROM (
                SELECT "from" as addr, 1 as sent, 0 as received FROM Transfer
                UNION ALL
                SELECT "to" as addr, 0 as sent, 1 as received FROM Transfer
            )
            GROUP BY addr"#,
        );
        assert_snapshot!(sql);
    }

    #[test]
    fn test_view_uniswap_volume() {
        let sql = generate_view_sql(
            "Swap(address indexed sender, uint256 amount0In, uint256 amount1In, uint256 amount0Out, uint256 amount1Out, address indexed to)",
            r#"SELECT 
                address as pair,
                toStartOfHour(block_timestamp) as hour,
                COUNT(*) as swap_count,
                SUM("amount0In") + SUM("amount0Out") as volume0,
                SUM("amount1In") + SUM("amount1Out") as volume1
            FROM Swap
            GROUP BY pair, hour"#,
        );
        assert_snapshot!(sql);
    }

    #[test]
    fn test_view_approval_allowances() {
        let sql = generate_view_sql(
            "Approval(address indexed owner, address indexed spender, uint256 value)",
            r#"SELECT 
                address as token,
                "owner",
                "spender",
                argMax("value", block_num) as current_allowance
            FROM Approval
            GROUP BY token, "owner", "spender""#,
        );
        assert_snapshot!(sql);
    }

    #[test]
    fn test_view_daily_stats() {
        let sql = generate_view_sql(
            "Transfer(address indexed from, address indexed to, uint256 value)",
            r#"SELECT 
                toDate(block_timestamp) as day,
                address as token,
                COUNT(*) as transfer_count,
                COUNT(DISTINCT "from") as unique_senders,
                COUNT(DISTINCT "to") as unique_receivers,
                SUM("value") as total_volume
            FROM Transfer
            GROUP BY day, token"#,
        );
        assert_snapshot!(sql);
    }

    #[test]
    fn test_view_whale_transfers() {
        let sql = generate_view_sql(
            "Transfer(address indexed from, address indexed to, uint256 value)",
            r#"SELECT block_num, "from", "to", "value"
            FROM Transfer
            WHERE "value" > 1000000000000000000000
            ORDER BY block_num DESC"#,
        );
        assert_snapshot!(sql);
    }

    #[test]
    fn test_view_filtered_token_holders() {
        let sql = generate_view_sql(
            "Transfer(address indexed from, address indexed to, uint256 value)",
            r#"SELECT "to" as holder, SUM(CAST("value" AS Int256)) as balance
            FROM Transfer
            WHERE address = '0xdAC17F958D2ee523a2206206994597C13D831ec7'
            GROUP BY holder
            HAVING balance > 0"#,
        );
        assert_snapshot!(sql);
    }
}
