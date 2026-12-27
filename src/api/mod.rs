pub mod head_poller;
mod views;
pub use views::is_valid_view_name;

use std::collections::HashMap;
use std::convert::Infallible;
use std::net::IpAddr;
use std::sync::{Arc, RwLock as StdRwLock};
use std::time::Duration;

use tokio::sync::{RwLock, Semaphore};

use anyhow::{Result as AnyhowResult, anyhow};
use axum::{
    Json, Router,
    extract::{Query, State},
    http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header},
    response::{
        IntoResponse, Response, Sse,
        sse::{Event as SseEvent, KeepAlive, KeepAliveStream},
    },
    routing::get,
};
use chrono::Utc;
use futures::Stream;
use serde::{Deserialize, Serialize};
use tower_http::cors::CorsLayer;
use tower_http::trace::TraceLayer;

use crate::broadcast::Broadcaster;
use crate::clickhouse::ClickHouseEngine;
use crate::config::HttpConfig;
use crate::db::Pool;
use crate::query::QueryTag;
use crate::service::{PostgresQuery, QueryOptions, QueryResult, SyncStatus};
use tokio_postgres::types::Type;

/// Required on requests that create or delete views.
pub const ADMIN_MUTATION_HEADER: &str = "x-tidx-admin";

pub type SharedPools = Arc<RwLock<HashMap<u64, Pool>>>;
pub type SharedClickHouseEngines = Arc<RwLock<HashMap<u64, Arc<ClickHouseEngine>>>>;

/// Per-chain ClickHouse configuration.
#[derive(Clone, Debug, Default)]
pub struct ChainClickHouseConfig {
    pub enabled: bool,
    pub url: String,
    pub failover_urls: Vec<String>,
}

pub type SharedClickHouseConfigs = Arc<RwLock<HashMap<u64, ChainClickHouseConfig>>>;
pub type SharedTrustedNetworks = Arc<StdRwLock<TrustedNetworks>>;
const MAX_CONCURRENT_API_QUERIES: usize = 32;
const MAX_LIVE_CONNECTIONS: usize = 20;

/// Per-process API limits, from `[http]`.
#[derive(Clone, Copy, Debug)]
pub struct ApiLimits {
    /// API statements that may run at once.
    pub max_concurrent_queries: usize,
    /// Live query streams accepted at once.
    pub max_live_connections: usize,
    /// Idle timeout for live query streams.
    pub live_idle_timeout: Duration,
    /// Maximum lifetime for live query streams.
    pub live_max_duration: Duration,
}

impl Default for ApiLimits {
    fn default() -> Self {
        Self {
            max_concurrent_queries: MAX_CONCURRENT_API_QUERIES,
            max_live_connections: MAX_LIVE_CONNECTIONS,
            live_idle_timeout: Duration::from_secs(300),
            live_max_duration: Duration::from_secs(3600),
        }
    }
}

impl From<&HttpConfig> for ApiLimits {
    fn from(http: &HttpConfig) -> Self {
        Self {
            max_concurrent_queries: http.max_concurrent_queries.max(1),
            max_live_connections: http.max_live_connections.max(1),
            live_idle_timeout: Duration::from_secs(http.live_idle_timeout_secs.max(1)),
            live_max_duration: Duration::from_secs(http.live_max_duration_secs.max(1)),
        }
    }
}

#[derive(Clone)]
pub struct AppState {
    /// Map of chain_id -> pool (hot-reloadable)
    pub pools: SharedPools,
    /// Default chain_id (first chain)
    pub default_chain_id: u64,
    pub broadcaster: Arc<Broadcaster>,
    /// Per-chain ClickHouse configuration (hot-reloadable)
    pub clickhouse_configs: SharedClickHouseConfigs,
    /// ClickHouse engines for OLAP queries (per chain)
    pub clickhouse_engines: SharedClickHouseEngines,
    /// Parsed admin and proxy CIDRs for admin operations (hot-reloadable)
    pub trusted_networks: SharedTrustedNetworks,
    /// Permits for the API statements that may run at once. One-shot queries
    /// and every statement of a live stream draw from the same permits.
    pub query_permits: Arc<Semaphore>,
    /// Live query streams accepted at once.
    pub max_live_connections: usize,
    /// Idle timeout for live query streams.
    pub live_idle_timeout: Duration,
    /// Maximum lifetime for live query streams.
    pub live_max_duration: Duration,
}

impl AppState {
    async fn get_pool(&self, chain_id: Option<u64>) -> Option<Pool> {
        let id = chain_id.unwrap_or(self.default_chain_id);
        self.pools.read().await.get(&id).cloned()
    }

    async fn get_clickhouse(&self, chain_id: Option<u64>) -> Option<Arc<ClickHouseEngine>> {
        let id = chain_id.unwrap_or(self.default_chain_id);
        self.clickhouse_engines.read().await.get(&id).cloned()
    }
}

/// Networks that matter for admin operations, kept together so one read of the
/// shared lock sees a single configuration even across a hot reload.
#[derive(Clone, Debug, Default)]
pub struct TrustedNetworks {
    /// Clients allowed to run admin operations (`http.trusted_cidrs`).
    pub admins: Vec<(IpAddr, u8)>,
    /// Reverse proxies whose `X-Forwarded-For` is believed
    /// (`http.trusted_proxies`). Membership here never grants admin access.
    pub proxies: Vec<(IpAddr, u8)>,
}

impl TrustedNetworks {
    /// Parse and validate both lists of an [`HttpConfig`].
    pub fn from_config(config: &HttpConfig) -> AnyhowResult<Self> {
        Ok(Self {
            admins: parse_cidrs(&config.trusted_cidrs)?,
            proxies: parse_cidrs(&config.trusted_proxies)?,
        })
    }

    /// Whether `ip` may run admin operations.
    pub fn is_admin(&self, ip: &IpAddr) -> bool {
        in_any_cidr(&self.admins, ip)
    }

    /// Whether `ip` is a trusted reverse proxy.
    pub fn is_proxy(&self, ip: &IpAddr) -> bool {
        in_any_cidr(&self.proxies, ip)
    }
}

fn in_any_cidr(cidrs: &[(IpAddr, u8)], ip: &IpAddr) -> bool {
    // A dual-stack listener reports IPv4 peers as `::ffff:a.b.c.d`, and proxies
    // and operators may write either form, so an IPv4 address matches a network
    // written in either form, whichever way it is spelled itself.
    let forms = match ip.to_canonical() {
        IpAddr::V4(v4) => [IpAddr::V4(v4), IpAddr::V6(v4.to_ipv6_mapped())],
        v6 @ IpAddr::V6(_) => [v6, v6],
    };
    cidrs
        .iter()
        .any(|(network, prefix)| forms.iter().any(|ip| ip_in_cidr(ip, network, *prefix)))
}

/// Parse CIDR strings into (network, prefix_len) tuples
pub fn parse_cidrs(cidrs: &[String]) -> AnyhowResult<Vec<(IpAddr, u8)>> {
    cidrs
        .iter()
        .map(|cidr| {
            let (ip, prefix) = cidr
                .split_once('/')
                .ok_or_else(|| anyhow!("Invalid CIDR '{cidr}': missing prefix"))?;
            let ip: IpAddr = ip
                .parse()
                .map_err(|e| anyhow!("Invalid CIDR '{cidr}': invalid IP address: {e}"))?;
            let prefix: u8 = prefix
                .parse()
                .map_err(|e| anyhow!("Invalid CIDR '{cidr}': invalid prefix: {e}"))?;
            let (ip, prefix) = match ip {
                IpAddr::V4(_) if prefix > 32 => {
                    return Err(anyhow!("Invalid CIDR '{cidr}': IPv4 prefix exceeds 32"));
                }
                IpAddr::V6(_) if prefix > 128 => {
                    return Err(anyhow!("Invalid CIDR '{cidr}': IPv6 prefix exceeds 128"));
                }
                // An IPv4-mapped network (`::ffff:a.b.c.d/n`) is stored as the
                // IPv4 network it names. Its prefix counts the 96 mapping bits,
                // so one below 96 would cover far more than IPv4.
                IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
                    Some(_) if prefix < 96 => {
                        return Err(anyhow!(
                            "Invalid CIDR '{cidr}': IPv4-mapped prefix must be at least 96 (write the IPv4 network instead)"
                        ));
                    }
                    Some(v4) => (IpAddr::V4(v4), prefix - 96),
                    None => (ip, prefix),
                },
                IpAddr::V4(_) => (ip, prefix),
            };
            if host_bits_set(&ip, prefix) {
                return Err(anyhow!(
                    "Invalid CIDR '{cidr}': address has bits set beyond the prefix"
                ));
            }
            Ok((ip, prefix))
        })
        .collect()
}

/// Whether `ip` has any bit set past the first `prefix_len` bits.
fn host_bits_set(ip: &IpAddr, prefix_len: u8) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let host = u32::MAX.checked_shr(u32::from(prefix_len)).unwrap_or(0);
            u32::from(*ip) & host != 0
        }
        IpAddr::V6(ip) => {
            let host = u128::MAX.checked_shr(u32::from(prefix_len)).unwrap_or(0);
            u128::from(*ip) & host != 0
        }
    }
}

/// Check if an IP is within a CIDR range
fn ip_in_cidr(ip: &IpAddr, network: &IpAddr, prefix_len: u8) -> bool {
    match (ip, network) {
        (IpAddr::V4(ip), IpAddr::V4(net)) => {
            if prefix_len > 32 {
                return false;
            }
            let mask = if prefix_len == 0 {
                0
            } else {
                u32::MAX << (32 - prefix_len)
            };
            (u32::from(*ip) & mask) == (u32::from(*net) & mask)
        }
        (IpAddr::V6(ip), IpAddr::V6(net)) => {
            if prefix_len > 128 {
                return false;
            }
            let ip_bits = u128::from(*ip);
            let net_bits = u128::from(*net);
            let mask = if prefix_len == 0 {
                0
            } else {
                u128::MAX << (128 - prefix_len)
            };
            (ip_bits & mask) == (net_bits & mask)
        }
        _ => false,
    }
}

pub fn router(
    pools: HashMap<u64, Pool>,
    default_chain_id: u64,
    broadcaster: Arc<Broadcaster>,
) -> AnyhowResult<Router<()>> {
    router_with_options(
        pools,
        default_chain_id,
        broadcaster,
        HashMap::new(),
        &HttpConfig::default(),
    )
}

pub fn router_with_options(
    pools: HashMap<u64, Pool>,
    default_chain_id: u64,
    broadcaster: Arc<Broadcaster>,
    clickhouse_configs: HashMap<u64, ChainClickHouseConfig>,
    http_config: &HttpConfig,
) -> AnyhowResult<Router<()>> {
    let trusted_networks = Arc::new(StdRwLock::new(TrustedNetworks::from_config(http_config)?));

    let state = AppState {
        pools: Arc::new(RwLock::new(pools)),
        default_chain_id,
        broadcaster,
        clickhouse_configs: Arc::new(RwLock::new(clickhouse_configs)),
        clickhouse_engines: Arc::new(RwLock::new(HashMap::new())),
        trusted_networks,
        query_permits: Arc::new(Semaphore::new(http_config.max_concurrent_queries.max(1))),
        max_live_connections: http_config.max_live_connections.max(1),
        live_idle_timeout: Duration::from_secs(http_config.live_idle_timeout_secs.max(1)),
        live_max_duration: Duration::from_secs(http_config.live_max_duration_secs.max(1)),
    };

    Ok(build_router(state, ApiMode::Full))
}

/// Which routes a process serves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ApiMode {
    /// Every route: what `tidx up` serves.
    Full,
    /// Read-only routes for `tidx serve`: queries, status and listing
    /// views. ClickHouse view creation and deletion are left out, so the
    /// horizontally scaled tier runs no DDL.
    Serve,
    /// Routes for `tidx sync`: health, status and view management. Queries
    /// are served by `tidx serve`.
    Sync,
}

pub fn router_shared(
    pools: SharedPools,
    default_chain_id: u64,
    broadcaster: Arc<Broadcaster>,
    clickhouse_configs: SharedClickHouseConfigs,
    clickhouse_engines: SharedClickHouseEngines,
    trusted_networks: SharedTrustedNetworks,
) -> Router<()> {
    router_shared_with_mode(
        pools,
        default_chain_id,
        broadcaster,
        clickhouse_configs,
        clickhouse_engines,
        trusted_networks,
        ApiMode::Full,
        ApiLimits::default(),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn router_shared_with_mode(
    pools: SharedPools,
    default_chain_id: u64,
    broadcaster: Arc<Broadcaster>,
    clickhouse_configs: SharedClickHouseConfigs,
    clickhouse_engines: SharedClickHouseEngines,
    trusted_networks: SharedTrustedNetworks,
    mode: ApiMode,
    limits: ApiLimits,
) -> Router<()> {
    let state = AppState {
        pools,
        default_chain_id,
        broadcaster,
        clickhouse_configs,
        clickhouse_engines,
        trusted_networks,
        query_permits: Arc::new(Semaphore::new(limits.max_concurrent_queries.max(1))),
        max_live_connections: limits.max_live_connections.max(1),
        live_idle_timeout: limits.live_idle_timeout,
        live_max_duration: limits.live_max_duration,
    };

    build_router(state, mode)
}

fn build_router(state: AppState, mode: ApiMode) -> Router<()> {
    let cors = CorsLayer::new()
        .allow_methods([Method::GET, Method::OPTIONS])
        .allow_headers([
            header::CONTENT_TYPE,
            header::AUTHORIZATION,
            HeaderName::from_static(crate::query::tag::CALLER_HEADER),
            HeaderName::from_static(crate::query::tag::REQUEST_ID_HEADER),
        ])
        .expose_headers([HeaderName::from_static(
            crate::query::tag::REQUEST_ID_HEADER,
        )])
        .allow_origin(tower_http::cors::Any);

    let mut router = Router::new()
        .route("/health", get(handle_health))
        .route("/status", get(handle_status));

    if mode != ApiMode::Sync {
        router = router.route(
            "/query",
            get(handle_query).layer(axum::middleware::from_fn_with_state(
                state.query_permits.clone(),
                limit_query,
            )),
        );
    }

    router = match mode {
        ApiMode::Serve => router
            .route("/views", get(views::list_views))
            .route("/views/{name}", get(views::get_view)),
        ApiMode::Full | ApiMode::Sync => router
            .route("/views", get(views::list_views).post(views::create_view))
            .route(
                "/views/{name}",
                get(views::get_view).delete(views::delete_view),
            ),
    };

    router
        .layer(cors)
        .layer(TraceLayer::new_for_http())
        .with_state(state)
}

/// Fails while a realtime sync tick in this process has been stuck for
/// [`crate::sync::liveness::STALL_AFTER`], so a stuck indexer gets restarted.
/// Processes without realtime sync (`tidx serve`) always answer OK.
async fn handle_health() -> Response {
    let stalled = crate::sync::liveness::global().stalled();
    if stalled.is_empty() {
        return (StatusCode::OK, "OK").into_response();
    }
    let detail = stalled
        .iter()
        .map(|(chain_id, silent)| format!("chain {chain_id} silent {}s", silent.as_secs()))
        .collect::<Vec<_>>()
        .join(", ");
    tracing::warn!(%detail, "Health check failing: realtime sync stalled");
    (
        StatusCode::SERVICE_UNAVAILABLE,
        format!("realtime sync stalled: {detail}"),
    )
        .into_response()
}

#[derive(Serialize)]
struct StatusResponse {
    ok: bool,
    version: &'static str,
    rev: &'static str,
    chains: Vec<SyncStatus>,
}

const VERSION: &str = env!("CARGO_PKG_VERSION");
const GIT_REV: &str = if let Some(rev) = option_env!("GIT_REV") {
    rev
} else {
    "dev"
};

async fn handle_status(State(state): State<AppState>) -> Result<Json<StatusResponse>, ApiError> {
    let mut all_chains = Vec::new();
    let pools: Vec<(u64, Pool)> = state
        .pools
        .read()
        .await
        .iter()
        .map(|(chain_id, pool)| (*chain_id, pool.clone()))
        .collect();
    for (chain_id, pool) in pools {
        let chains = crate::service::get_all_status(&pool).await.map_err(|e| {
            ApiError::QueryError(format!("Failed to load status for chain {chain_id}: {e}"))
        })?;
        if chains.is_empty() {
            all_chains.push(empty_status(chain_id));
        } else {
            all_chains.extend(chains);
        }
    }
    all_chains.sort_by_key(|chain| chain.chain_id);

    // Populate per-table store status for each chain
    let ch_configs = state.clickhouse_configs.read().await;
    for chain in &mut all_chains {
        let chain_id = chain.chain_id as u64;

        // PostgreSQL per-table watermarks (from in-memory atomics, no table scans)
        let (pg_blocks, pg_txs, pg_logs, pg_receipts) =
            crate::metrics::get_sink_watermarks(chain_id, "postgres");
        let (pg_bc, pg_tc, pg_lc, pg_rc) =
            crate::metrics::get_sink_row_counts(chain_id, "postgres");
        if pg_blocks.is_some() || pg_txs.is_some() || pg_logs.is_some() || pg_receipts.is_some() {
            chain.postgres = Some(crate::service::StoreStatus {
                blocks: pg_blocks,
                txs: pg_txs,
                logs: pg_logs,
                receipts: pg_receipts,
                rate: crate::metrics::get_sink_block_rate(chain_id, "postgres"),
                blocks_count: Some(pg_bc),
                txs_count: Some(pg_tc),
                logs_count: Some(pg_lc),
                receipts_count: Some(pg_rc),
            });
        }

        // ClickHouse per-table watermarks (from in-memory atomics, no table scans)
        if ch_configs.get(&chain_id).is_some_and(|c| c.enabled) {
            let (ch_blocks, ch_txs, ch_logs, ch_receipts) =
                crate::metrics::get_sink_watermarks(chain_id, "clickhouse");
            let (ch_bc, ch_tc, ch_lc, ch_rc) =
                crate::metrics::get_sink_row_counts(chain_id, "clickhouse");
            if ch_blocks.is_some() || ch_txs.is_some() || ch_logs.is_some() || ch_receipts.is_some()
            {
                chain.clickhouse = Some(crate::service::StoreStatus {
                    blocks: ch_blocks,
                    txs: ch_txs,
                    logs: ch_logs,
                    receipts: ch_receipts,
                    rate: crate::metrics::get_sink_block_rate(chain_id, "clickhouse"),
                    blocks_count: Some(ch_bc),
                    txs_count: Some(ch_tc),
                    logs_count: Some(ch_lc),
                    receipts_count: Some(ch_rc),
                });
            }
        }
    }

    Ok(Json(StatusResponse {
        ok: true,
        version: VERSION,
        rev: GIT_REV,
        chains: all_chains,
    }))
}

fn empty_status(chain_id: u64) -> SyncStatus {
    SyncStatus {
        chain_id: chain_id as i64,
        head_num: 0,
        synced_num: 0,
        tip_num: 0,
        lag: 0,
        gap_blocks: 0,
        gaps: Vec::new(),
        backfill_num: None,
        backfill_remaining: 0,
        archive_backfill_num: None,
        archive_tip_num: None,
        archive_backfill_remaining: None,
        sync_rate: None,
        eta_secs: None,
        updated_at: Utc::now(),
        postgres: None,
        clickhouse: None,
    }
}

#[derive(Deserialize)]
pub struct QueryParams {
    /// SQL query (SELECT only)
    sql: String,
    /// Chain ID to query (required)
    #[serde(alias = "chain_id")]
    #[serde(rename = "chainId")]
    chain_id: u64,
    /// Enable live streaming mode (SSE) - streams updates on new blocks
    #[serde(default)]
    live: bool,
    /// Query timeout in milliseconds
    #[serde(default = "default_timeout")]
    timeout_ms: u64,
    /// Maximum rows to return
    #[serde(default = "default_limit")]
    limit: i64,
    /// Query executor: "postgres" (default) or "clickhouse".
    /// "tiered" is a legacy alias for engine=postgres&source=postgres-clickhouse.
    #[serde(default)]
    engine: Option<String>,
    /// Where the data lives: "postgres" (hot window), "clickhouse" (full
    /// archive via pg_clickhouse when engine=postgres), or
    /// "postgres-clickhouse" (tiered: hot PG window + cold ClickHouse
    /// archive). Defaults to "postgres-clickhouse" for engine=postgres and
    /// "clickhouse" for engine=clickhouse.
    #[serde(default)]
    source: Option<String>,
}

fn default_timeout() -> u64 {
    5000
}
fn default_limit() -> i64 {
    crate::query::HARD_LIMIT_MAX
}

/// Extract all `signature` query params from the raw query string.
/// Supports multiple params: `?signature=Transfer(...)&signature=Approval(...)`
fn extract_signatures(query_str: Option<&str>) -> Vec<String> {
    let Some(qs) = query_str else { return vec![] };
    form_urlencoded::parse(qs.as_bytes())
        .filter(|(key, _)| key == "signature")
        .map(|(_, value)| value.into_owned())
        .collect()
}

#[derive(Serialize)]
struct QueryResponse {
    #[serde(flatten)]
    result: QueryResult,
    ok: bool,
}

async fn limit_query(
    State(permits): State<Arc<Semaphore>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let Ok(permit) = permits.acquire_owned().await else {
        return StatusCode::SERVICE_UNAVAILABLE.into_response();
    };
    crate::service::QUERY_PERMIT
        .scope(Arc::new(permit), next.run(request))
        .await
}

async fn handle_query(
    State(state): State<AppState>,
    headers: HeaderMap,
    uri: axum::http::Uri,
    Query(params): Query<QueryParams>,
) -> Response {
    let header = |name: &str| headers.get(name).and_then(|v| v.to_str().ok());
    let caller = header(QueryTag::CALLER_HEADER_NAME).map(str::to_owned);
    // Reuse the gateway's request ID (or make one) for every query this
    // request runs, and echo it so callers can quote it.
    let request_id = QueryTag::new("query", None, header(QueryTag::REQUEST_ID_HEADER_NAME))
        .request_id()
        .to_owned();
    let mut response = Box::pin(route_query(state, uri, params, caller, request_id.clone())).await;
    if let Ok(value) = HeaderValue::from_str(&request_id) {
        response.headers_mut().insert(
            HeaderName::from_static(crate::query::tag::REQUEST_ID_HEADER),
            value,
        );
    }
    response
}

async fn route_query(
    state: AppState,
    uri: axum::http::Uri,
    params: QueryParams,
    caller: Option<String>,
    request_id: String,
) -> Response {
    let signatures = extract_signatures(uri.query());

    // Live streaming serves the hot PostgreSQL window, so bare ?live=true
    // stays on plain PostgreSQL instead of the tiered default source.
    let source = if params.live
        && params.source.is_none()
        && matches!(params.engine.as_deref(), None | Some("postgres"))
    {
        Some("postgres")
    } else {
        params.source.as_deref()
    };

    let route = match crate::query::QueryRoute::resolve(params.engine.as_deref(), source) {
        Ok(route) => route,
        Err(e) => return ApiError::BadRequest(e).into_response(),
    };

    if params.live {
        if route != crate::query::QueryRoute::Postgres {
            return ApiError::BadRequest(format!(
                "{route} is not supported with live=true (use plain PostgreSQL for real-time streaming)"
            ))
            .into_response();
        }
        let tag = QueryTag::new("query.live", caller.as_deref(), Some(&request_id));
        handle_query_live(state, params, signatures, tag)
            .await
            .into_response()
    } else {
        let route_name = format!("query.{route}");
        let tag = QueryTag::new(&route_name, caller.as_deref(), Some(&request_id));
        let start = std::time::Instant::now();
        let response = tag
            .scope(Box::pin(handle_query_once(
                state, params, signatures, route,
            )))
            .await
            .into_response();
        crate::metrics::record_api_query(&route_name, response.status().as_u16(), start.elapsed());
        response
    }
}

async fn handle_query_once(
    state: AppState,
    params: QueryParams,
    signatures: Vec<String>,
    route: crate::query::QueryRoute,
) -> Result<Json<QueryResponse>, ApiError> {
    let pool = state
        .get_pool(Some(params.chain_id))
        .await
        .ok_or_else(|| ApiError::BadRequest(format!("Unknown chain_id: {}", params.chain_id)))?;

    let options = QueryOptions {
        timeout_ms: params.timeout_ms.clamp(100, 30000),
        limit: params.limit.clamp(1, crate::query::HARD_LIMIT_MAX),
    };

    let sigs: Vec<&str> = signatures.iter().map(String::as_str).collect();

    let map_pg_err = |e: anyhow::Error| {
        // run_pg_query reduces timeouts (elapsed deadline, SQLSTATE 57014
        // cancels) to exactly this marker; server text must not match.
        if e.to_string() == "Query timeout" {
            ApiError::Timeout
        } else {
            ApiError::QueryError(e.to_string())
        }
    };

    let result = match route {
        crate::query::QueryRoute::ClickHouse => {
            // ClickHouse directly for OLAP queries
            let clickhouse = state
                .get_clickhouse(Some(params.chain_id))
                .await
                .ok_or_else(|| {
                    ApiError::BadRequest(format!(
                        "ClickHouse not configured for chain_id: {}",
                        params.chain_id
                    ))
                })?;

            crate::service::execute_query_clickhouse(&clickhouse, &params.sql, &sigs, &options)
                .await
                .map_err(|e| ApiError::QueryError(e.to_string()))?
        }
        crate::query::QueryRoute::Tiered => {
            // Split hot/cold at the prune boundary when possible; otherwise
            // PostgreSQL over tiered.* views (hot PG window + ClickHouse archive).
            let clickhouse = state.get_clickhouse(Some(params.chain_id)).await;
            crate::service::execute_query_tiered(
                &pool,
                clickhouse.as_deref(),
                params.chain_id,
                &params.sql,
                &sigs,
                &options,
            )
            .await
            .map_err(map_pg_err)?
        }
        crate::query::QueryRoute::PostgresViaClickHouse => {
            // PostgreSQL over the ch.* pg_clickhouse foreign tables: full
            // ClickHouse archive, no hot PostgreSQL arm.
            crate::service::execute_query_postgres_via_clickhouse(
                &pool,
                &params.sql,
                &sigs,
                &options,
            )
            .await
            .map_err(map_pg_err)?
        }
        crate::query::QueryRoute::Postgres => {
            crate::service::execute_query_postgres(&pool, &params.sql, &sigs, &options)
                .await
                .map_err(map_pg_err)?
        }
    };

    Ok(Json(QueryResponse { result, ok: true }))
}

type SseStream = std::pin::Pin<Box<dyn Stream<Item = Result<SseEvent, Infallible>> + Send>>;

/// Maximum blocks to catch up in a single update (prevents query multiplication attack)
const MAX_CATCHUP_BLOCKS: u64 = 10;

/// Compute an instant `duration` from now, clamping to avoid overflow on
/// very large configured values.
fn deadline_from_now(duration: Duration) -> tokio::time::Instant {
    let now = tokio::time::Instant::now();
    now.checked_add(duration)
        .unwrap_or(now + Duration::from_secs(100 * 365 * 24 * 3600))
}

async fn handle_query_live(
    state: AppState,
    params: QueryParams,
    signatures: Vec<String>,
    tag: QueryTag,
) -> Sse<KeepAliveStream<SseStream>> {
    let mut rx = state.broadcaster.subscribe();
    if state.broadcaster.receiver_count() > state.max_live_connections {
        let stream: SseStream = Box::pin(async_stream::stream! {
            yield Ok(SseEvent::default()
                .event("error")
                .json_data(serde_json::json!({ "ok": false, "error": "Live stream capacity reached" }))
                .unwrap());
        });
        return Sse::new(stream).keep_alive(KeepAlive::default());
    }

    let pool = match state.get_pool(Some(params.chain_id)).await {
        Some(p) => p,
        None => {
            let stream: SseStream = Box::pin(async_stream::stream! {
                yield Ok(SseEvent::default()
                    .event("error")
                    .json_data(serde_json::json!({ "ok": false, "error": "Unknown chain_id" }))
                    .unwrap());
            });
            return Sse::new(stream).keep_alive(KeepAlive::default());
        }
    };

    let sql = params.sql;
    let options = QueryOptions {
        timeout_ms: params.timeout_ms.clamp(100, 30000),
        limit: params.limit.clamp(1, crate::query::HARD_LIMIT_MAX),
    };
    let permits = state.query_permits.clone();
    let idle_timeout = state.live_idle_timeout;
    let max_duration = state.live_max_duration;

    let stream = async_stream::stream! {
        // The chain's announced head, read before the initial query: that
        // query sees every block up to it, and each block announced after it
        // is queried on its own. Read after the query instead, a block that
        // arrived meanwhile would be in neither.
        //
        // The stream's lifetime starts here, so the head lookup counts
        // against it too.
        let max_deadline = deadline_from_now(max_duration);
        let tip = tokio::time::timeout_at(max_deadline, head_poller::fetch_tip(&pool, params.chain_id)).await;
        let Ok(tip) = tip else {
            yield Ok(SseEvent::default()
                .event("error")
                .json_data(serde_json::json!({ "ok": false, "error": "Stream duration limit reached" }))
                .unwrap());
            return;
        };
        let mut last_block_num: u64 = tip.ok().flatten().unwrap_or(0);
        let sigs: Vec<&str> = signatures.iter().map(String::as_str).collect();
        let mut block_query: Option<PostgresQuery> = None;

        // Execute initial query (live streaming uses Postgres for realtime data)
        let initial = tag.clone().scope(execute_live_query(&permits, &pool, &sql, &sigs, &options));
        match tokio::time::timeout_at(max_deadline, initial).await {
            Err(_) => {
                yield Ok(SseEvent::default()
                    .event("error")
                    .json_data(serde_json::json!({ "ok": false, "error": "Stream duration limit reached" }))
                    .unwrap());
                return;
            }
            Ok(r) => match r {
            Ok(result) => {
                yield Ok(SseEvent::default()
                    .event("result")
                    .json_data(QueryResponse { result, ok: true })
                    .unwrap());
            }
            Err(e) => {
                yield Ok(SseEvent::default()
                    .event("error")
                    .json_data(serde_json::json!({ "ok": false, "error": e.to_string() }))
                    .unwrap());
                return;
            }
        }}

        let mut idle_deadline = deadline_from_now(idle_timeout);

        // Stream updates on each new block
        loop {
            let deadline = idle_deadline.min(max_deadline);

            match tokio::time::timeout_at(deadline, rx.recv()).await {
                Ok(Ok(update)) => {
                    if update.chain_id != params.chain_id {
                        // Don't reset idle deadline for other chains
                        continue;
                    }

                    if update.block_num <= last_block_num {
                        idle_deadline = deadline_from_now(idle_timeout);
                        continue;
                    }

                    // Reset idle deadline on a matching chain update
                    idle_deadline = deadline_from_now(idle_timeout);

                    let start = last_block_num + 1;
                    let end = update.block_num;

                    // Limit catch-up to prevent query multiplication DoS
                    let blocks_behind = end - start + 1;
                    if blocks_behind > MAX_CATCHUP_BLOCKS {
                        yield Ok(SseEvent::default()
                            .event("lagged")
                            .json_data(serde_json::json!({
                                "skipped": blocks_behind - MAX_CATCHUP_BLOCKS,
                                "reason": "catch-up limit exceeded"
                            }))
                            .unwrap());
                        last_block_num = end - MAX_CATCHUP_BLOCKS;
                    }

                    // Filter by each block for per-block streaming
                    let catch_up_start = last_block_num + 1;
                    for block_num in catch_up_start..=end {
                        // The block number is a parameter, so the query is
                        // rewritten and validated once for the stream.
                        if block_query.is_none() {
                            let prepared = tokio::time::timeout_at(max_deadline, async {
                                let filtered = inject_block_filter(&sql).map_err(|e| anyhow!(e))?;
                                PostgresQuery::prepare(&filtered, &sigs, &options).await
                            }).await;
                            match prepared {
                                Err(_) => {
                                    yield Ok(SseEvent::default()
                                        .event("error")
                                        .json_data(serde_json::json!({ "ok": false, "error": "Stream duration limit reached" }))
                                        .unwrap());
                                    return;
                                }
                                Ok(Ok(query)) => block_query = Some(query),
                                Ok(Err(e)) => {
                                    yield Ok(SseEvent::default()
                                        .event("error")
                                        .json_data(serde_json::json!({ "ok": false, "error": e.to_string() }))
                                        .unwrap());
                                    return;
                                }
                            }
                        }
                        let Some(query) = &block_query else { continue };
                        let block_query_run = tag.clone().scope(execute_live_block_query(&permits, &pool, query, block_num as i64, &options));
                        match tokio::time::timeout_at(max_deadline, block_query_run).await {
                            Err(_) => {
                                yield Ok(SseEvent::default()
                                    .event("error")
                                    .json_data(serde_json::json!({ "ok": false, "error": "Stream duration limit reached" }))
                                    .unwrap());
                                return;
                            }
                            Ok(Ok(result)) => {
                                yield Ok(SseEvent::default()
                                    .event("result")
                                    .json_data(QueryResponse { result, ok: true })
                                    .unwrap());
                            }
                            Ok(Err(e)) => {
                                yield Ok(SseEvent::default()
                                    .event("error")
                                    .json_data(serde_json::json!({ "ok": false, "error": e.to_string() }))
                                    .unwrap());
                            }
                        }
                    }
                    last_block_num = end;
                }
                Ok(Err(tokio::sync::broadcast::error::RecvError::Lagged(n))) => {
                    yield Ok(SseEvent::default()
                        .event("lagged")
                        .json_data(serde_json::json!({ "skipped": n }))
                        .unwrap());
                }
                Ok(Err(tokio::sync::broadcast::error::RecvError::Closed)) => {
                    break;
                }
                Err(_) => {
                    let msg = if tokio::time::Instant::now() >= max_deadline {
                        "Stream duration limit reached"
                    } else {
                        "Stream idle timeout"
                    };
                    yield Ok(SseEvent::default()
                        .event("error")
                        .json_data(serde_json::json!({ "ok": false, "error": msg }))
                        .unwrap());
                    break;
                }
            }
        }
    };

    let stream: SseStream = Box::pin(stream);
    Sse::new(stream).keep_alive(KeepAlive::default())
}

/// Runs one statement of a live stream under an API query permit.
///
/// The route's concurrency limit is released as soon as the SSE response
/// starts, so each statement the stream runs afterwards takes a permit from
/// the same budget for as long as it executes.
async fn execute_live_query(
    permits: &Arc<Semaphore>,
    pool: &Pool,
    sql: &str,
    signatures: &[&str],
    options: &QueryOptions,
) -> AnyhowResult<QueryResult> {
    let permit = Arc::new(permits.clone().acquire_owned().await?);
    crate::service::QUERY_PERMIT
        .scope(
            permit,
            crate::service::execute_query_postgres(pool, sql, signatures, options),
        )
        .await
}

/// Runs a prepared block query under the same API query permit budget.
async fn execute_live_block_query(
    permits: &Arc<Semaphore>,
    pool: &Pool,
    query: &PostgresQuery,
    block_num: i64,
    options: &QueryOptions,
) -> AnyhowResult<QueryResult> {
    let permit = Arc::new(permits.clone().acquire_owned().await?);
    crate::service::QUERY_PERMIT
        .scope(
            permit,
            query.execute(pool, &[(&block_num, Type::INT8)], options),
        )
        .await
}

/// Inject a block number filter into SQL query for live streaming.
/// Transforms queries to only return data for the block bound to `$1`.
/// Uses 'num' for blocks table, 'block_num' for txs/logs tables.
///
/// Uses sqlparser AST manipulation to safely add the filter condition,
/// avoiding SQL injection risks from string-based splicing.
#[doc(hidden)]
pub fn inject_block_filter(sql: &str) -> Result<String, ApiError> {
    use sqlparser::ast::{BinaryOperator, Expr, Ident, SetExpr, Statement, Value};
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    let dialect = GenericDialect {};
    let mut statements = Parser::parse_sql(&dialect, sql)
        .map_err(|e| ApiError::BadRequest(format!("SQL parse error: {e}")))?;

    if statements.len() != 1 {
        return Err(ApiError::BadRequest(
            "Live mode requires exactly one SQL statement".to_string(),
        ));
    }

    let stmt = &mut statements[0];
    let query = match stmt {
        Statement::Query(q) => q,
        _ => {
            return Err(ApiError::BadRequest(
                "Live mode requires a SELECT query".to_string(),
            ));
        }
    };

    let select = match query.body.as_mut() {
        SetExpr::Select(s) => s,
        _ => {
            return Err(ApiError::BadRequest(
                "Live mode requires a simple SELECT query (UNION/INTERSECT not supported)"
                    .to_string(),
            ));
        }
    };

    // When the table is aliased (`FROM txs AS t`, `FROM txs t`) only the alias
    // is a valid qualifier in the WHERE clause, so qualify the injected column
    // with it; otherwise fall back to the table name itself.
    let (table_name, qualifier): (String, Ident) = select
        .from
        .first()
        .and_then(|twj| match &twj.relation {
            sqlparser::ast::TableFactor::Table { name, alias, .. } => {
                let table = name.0.last().and_then(|part| part.as_ident())?;
                let qualifier = alias
                    .as_ref()
                    .map(|alias| alias.name.clone())
                    .unwrap_or_else(|| table.clone());
                Some((table.value.to_lowercase(), qualifier))
            }
            _ => None,
        })
        .ok_or_else(|| {
            ApiError::BadRequest("Live mode requires a query with a FROM table clause".to_string())
        })?;

    let col_name = if table_name == "blocks" {
        "num"
    } else {
        "block_num"
    };

    let col_expr = Expr::CompoundIdentifier(vec![qualifier, Ident::new(col_name)]);

    let block_filter = Expr::BinaryOp {
        left: Box::new(col_expr),
        op: BinaryOperator::Eq,
        right: Box::new(Expr::Value(Value::Placeholder("$1".to_string()).into())),
    };

    select.selection = Some(match select.selection.take() {
        Some(existing) => Expr::BinaryOp {
            left: Box::new(Expr::Nested(Box::new(existing))),
            op: BinaryOperator::And,
            right: Box::new(block_filter),
        },
        None => block_filter,
    });

    Ok(stmt.to_string())
}

#[derive(Debug)]
pub enum ApiError {
    BadRequest(String),
    Timeout,
    QueryError(String),
    #[allow(dead_code)]
    Internal(String),
    Forbidden(String),
    NotFound(String),
}

impl std::fmt::Display for ApiError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ApiError::BadRequest(msg) => write!(f, "{msg}"),
            ApiError::Timeout => write!(f, "Query timeout"),
            ApiError::QueryError(msg) => write!(f, "{msg}"),
            ApiError::Internal(msg) => write!(f, "{msg}"),
            ApiError::Forbidden(msg) => write!(f, "{msg}"),
            ApiError::NotFound(msg) => write!(f, "{msg}"),
        }
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> axum::response::Response {
        let (status, message) = match self {
            ApiError::BadRequest(msg) => (StatusCode::BAD_REQUEST, msg),
            ApiError::Timeout => (StatusCode::REQUEST_TIMEOUT, "Query timeout".to_string()),
            ApiError::QueryError(msg) => (StatusCode::UNPROCESSABLE_ENTITY, msg),
            ApiError::Internal(msg) => (StatusCode::INTERNAL_SERVER_ERROR, msg),
            ApiError::Forbidden(msg) => (StatusCode::FORBIDDEN, msg),
            ApiError::NotFound(msg) => (StatusCode::NOT_FOUND, msg),
        };

        let body = serde_json::json!({
            "ok": false,
            "error": message
        });

        (status, Json(body)).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::StreamExt;
    use std::time::Duration;

    #[test]
    fn test_parse_cidrs() {
        let cidrs = vec![
            "100.64.0.0/10".to_string(),
            "10.0.0.0/8".to_string(),
            "192.168.1.0/24".to_string(),
        ];
        let parsed = parse_cidrs(&cidrs).unwrap();
        assert_eq!(parsed.len(), 3);
        assert_eq!(parsed[0], ("100.64.0.0".parse().unwrap(), 10));
        assert_eq!(parsed[1], ("10.0.0.0".parse().unwrap(), 8));
        assert_eq!(parsed[2], ("192.168.1.0".parse().unwrap(), 24));
    }

    #[test]
    fn test_parse_cidrs_invalid() {
        let cidrs = vec![
            "invalid".to_string(),
            "100.64.0.0".to_string(),     // Missing prefix
            "100.64.0.0/abc".to_string(), // Invalid prefix
        ];
        assert!(parse_cidrs(&cidrs).is_err());
        assert!(parse_cidrs(&["100.64.0.0/33".to_string()]).is_err());
        assert!(parse_cidrs(&["fd7a:115c:a1e0::/129".to_string()]).is_err());
        // Host bits beyond the prefix
        assert!(parse_cidrs(&["100.64.0.1/10".to_string()]).is_err());
        assert!(parse_cidrs(&["fd7a:115c:a1e0::1/48".to_string()]).is_err());
        // An IPv4-mapped network with a prefix that reaches past the mapping
        assert!(parse_cidrs(&["::ffff:100.64.0.0/10".to_string()]).is_err());
        assert!(parse_cidrs(&["::ffff:0.0.0.0/95".to_string()]).is_err());
    }

    #[test]
    fn test_parse_cidrs_maps_ipv4_mapped_networks_to_ipv4() {
        let cidrs = vec![
            "::ffff:100.64.0.0/106".to_string(),
            "::ffff:127.0.0.1/128".to_string(),
            "::ffff:0.0.0.0/96".to_string(),
        ];
        let parsed = parse_cidrs(&cidrs).unwrap();
        assert_eq!(parsed[0], ("100.64.0.0".parse().unwrap(), 10));
        assert_eq!(parsed[1], ("127.0.0.1".parse().unwrap(), 32));
        assert_eq!(parsed[2], ("0.0.0.0".parse().unwrap(), 0));
    }

    #[test]
    fn test_ipv4_mapped_network_trusts_only_its_ipv4_range() {
        let networks = TrustedNetworks {
            admins: parse_cidrs(&["::ffff:100.64.0.0/106".to_string()]).unwrap(),
            proxies: Vec::new(),
        };
        for ip in ["100.64.0.1", "::ffff:100.100.1.1"] {
            assert!(networks.is_admin(&ip.parse().unwrap()), "{ip}");
        }
        for ip in ["127.0.0.1", "::ffff:127.0.0.1", "10.0.0.1", "::1", "::"] {
            assert!(!networks.is_admin(&ip.parse().unwrap()), "{ip}");
        }
    }

    #[test]
    fn test_router_with_options_rejects_invalid_trusted_cidr() {
        let http_config = HttpConfig {
            trusted_cidrs: vec!["100.64.0.0/33".to_string()],
            ..Default::default()
        };

        let result = router_with_options(
            HashMap::new(),
            0,
            Arc::new(Broadcaster::new()),
            HashMap::new(),
            &http_config,
        );

        assert!(result.is_err());
    }

    #[test]
    fn test_router_with_options_rejects_invalid_trusted_proxy() {
        let http_config = HttpConfig {
            trusted_proxies: vec!["100.64.0.0/33".to_string()],
            ..Default::default()
        };

        let result = router_with_options(
            HashMap::new(),
            0,
            Arc::new(Broadcaster::new()),
            HashMap::new(),
            &http_config,
        );

        assert!(result.is_err());
    }

    #[test]
    fn test_trusted_ip_fails_closed_when_empty() {
        let state = AppState {
            pools: Arc::new(RwLock::new(HashMap::new())),
            default_chain_id: 0,
            broadcaster: Arc::new(Broadcaster::new()),
            clickhouse_configs: Arc::new(RwLock::new(HashMap::new())),
            clickhouse_engines: Arc::new(RwLock::new(HashMap::new())),
            trusted_networks: Arc::default(),
            query_permits: Arc::new(Semaphore::new(MAX_CONCURRENT_API_QUERIES)),
            max_live_connections: MAX_LIVE_CONNECTIONS,
            live_idle_timeout: Duration::from_secs(300),
            live_max_duration: Duration::from_secs(3600),
        };
        let networks = state.trusted_networks.read().unwrap();
        assert!(!networks.is_admin(&"127.0.0.1".parse().unwrap()));
    }

    #[test]
    fn test_http_config_default_trusts_only_loopback() {
        let parsed = parse_cidrs(&HttpConfig::default().trusted_cidrs).unwrap();
        assert!(parsed.contains(&("127.0.0.1".parse().unwrap(), 32)));
        assert!(parsed.contains(&("::1".parse().unwrap(), 128)));
    }

    #[test]
    fn test_ip_in_cidr_v4() {
        let network: IpAddr = "100.64.0.0".parse().unwrap();

        // Inside 100.64.0.0/10
        assert!(ip_in_cidr(&"100.64.0.1".parse().unwrap(), &network, 10));
        assert!(ip_in_cidr(&"100.100.50.25".parse().unwrap(), &network, 10));
        assert!(ip_in_cidr(
            &"100.127.255.255".parse().unwrap(),
            &network,
            10
        ));

        // Outside 100.64.0.0/10
        assert!(!ip_in_cidr(&"100.0.0.1".parse().unwrap(), &network, 10));
        assert!(!ip_in_cidr(&"100.128.0.0".parse().unwrap(), &network, 10));
        assert!(!ip_in_cidr(&"192.168.1.1".parse().unwrap(), &network, 10));
    }

    #[test]
    fn test_ip_in_cidr_v6() {
        let network: IpAddr = "fd7a:115c:a1e0::".parse().unwrap();

        // Inside fd7a:115c:a1e0::/48
        assert!(ip_in_cidr(
            &"fd7a:115c:a1e0::1".parse().unwrap(),
            &network,
            48
        ));
        assert!(ip_in_cidr(
            &"fd7a:115c:a1e0:ffff::1".parse().unwrap(),
            &network,
            48
        ));

        // Outside fd7a:115c:a1e0::/48
        assert!(!ip_in_cidr(
            &"fd7a:115c:a1e1::1".parse().unwrap(),
            &network,
            48
        ));
        assert!(!ip_in_cidr(&"2001:db8::1".parse().unwrap(), &network, 48));
    }

    #[tokio::test]
    async fn test_live_stream_statements_wait_for_a_query_permit() {
        // Nothing listens on port 1, so a statement that starts fails at once.
        let mut config = deadpool_postgres::Config::new();
        config.url = Some("postgres://tidx@127.0.0.1:1/tidx".to_string());
        let pool = config
            .create_pool(
                Some(deadpool_postgres::Runtime::Tokio1),
                tokio_postgres::NoTls,
            )
            .unwrap();
        let state = AppState {
            pools: Arc::new(RwLock::new(HashMap::from([(1, pool)]))),
            default_chain_id: 1,
            broadcaster: Arc::new(Broadcaster::new()),
            clickhouse_configs: Arc::new(RwLock::new(HashMap::new())),
            clickhouse_engines: Arc::new(RwLock::new(HashMap::new())),
            trusted_networks: Arc::default(),
            query_permits: Arc::new(Semaphore::new(0)),
            max_live_connections: MAX_LIVE_CONNECTIONS,
            live_idle_timeout: Duration::from_secs(300),
            live_max_duration: Duration::from_secs(3600),
        };
        let permits = state.query_permits.clone();
        let params = QueryParams {
            sql: "SELECT num FROM blocks".to_string(),
            chain_id: 1,
            live: true,
            timeout_ms: 1_000,
            limit: 1,
            engine: None,
            source: None,
        };
        let mut events = handle_query_live(
            state,
            params,
            vec![],
            QueryTag::new("query.live", None, None),
        )
        .await
        .into_response()
        .into_body()
        .into_data_stream();

        // Every permit is taken, so the stream must not run its first statement.
        assert!(
            tokio::time::timeout(Duration::from_millis(200), events.next())
                .await
                .is_err()
        );

        permits.add_permits(1);
        let event = tokio::time::timeout(Duration::from_secs(5), events.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(String::from_utf8_lossy(&event).starts_with("event: error"));
    }

    #[test]
    fn deadline_from_now_does_not_panic_on_max_duration() {
        // Very large configured durations must not panic on Instant overflow.
        let d = deadline_from_now(Duration::from_secs(u64::MAX));
        assert!(d > tokio::time::Instant::now());
    }

    #[tokio::test]
    async fn test_live_stream_with_max_duration_values_does_not_panic() {
        // AppState with u64::MAX-second timeouts must not panic when a
        // live stream is opened.
        let broadcaster = Arc::new(Broadcaster::new());
        let _receivers: Vec<_> = (0..20).map(|_| broadcaster.subscribe()).collect();
        let state = AppState {
            pools: Arc::new(RwLock::new(HashMap::new())),
            default_chain_id: 1,
            broadcaster,
            clickhouse_configs: Arc::new(RwLock::new(HashMap::new())),
            clickhouse_engines: Arc::new(RwLock::new(HashMap::new())),
            trusted_networks: Arc::default(),
            query_permits: Arc::new(Semaphore::new(1)),
            max_live_connections: MAX_LIVE_CONNECTIONS,
            live_idle_timeout: Duration::from_secs(u64::MAX),
            live_max_duration: Duration::from_secs(u64::MAX),
        };
        // The capacity is full so the stream returns an error event immediately
        // without reaching the deadline arithmetic; this verifies construction
        // doesn't panic. The deadline helper is tested separately above.
        let sse = handle_query_live(
            state,
            QueryParams {
                sql: "SELECT 1".to_string(),
                chain_id: 1,
                live: true,
                timeout_ms: 1_000,
                limit: 1,
                engine: None,
                source: None,
            },
            vec![],
            QueryTag::new("query.live", None, None),
        )
        .await;
        let response = sse.into_response();
        let body = tokio::time::timeout(
            Duration::from_secs(1),
            axum::body::to_bytes(response.into_body(), usize::MAX),
        )
        .await
        .unwrap()
        .unwrap();
        let text = String::from_utf8_lossy(&body);
        assert!(text.contains("Live stream capacity reached"), "got: {text}");
    }
}
