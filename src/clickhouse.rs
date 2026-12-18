//! ClickHouse OLAP engine for analytical queries.
//!
//! Reads from tables populated by the direct-write ClickHouseSink.
//! Provides vectorized columnar execution for OLAP queries.
//!
//! Supports multiple ClickHouse instances per chain with failover:
//! queries go to the primary instance and automatically fail over
//! to secondary instances if the primary is unavailable.

mod wide_integers;

use anyhow::{Result, anyhow};
use sqlparser::dialect::ClickHouseDialect;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tracing::{debug, error, info, warn};

use crate::config::ClickHouseConfig;
use crate::query::{
    HARD_LIMIT_MAX, apply_event_signature_ctes_clickhouse, convert_timestamp_literals_clickhouse,
    hoist_set_operation_order_by_clickhouse, prepare_blocking, trim_statement_delimiters,
    validate_clickhouse_query,
};

const MAX_QUERY_RESULT_BYTES: usize = 10 * 1024 * 1024;

/// Working memory ClickHouse may use for one public API query; internal
/// queries keep the server profile's limit.
///
/// The row and result-size caps only bound what a query returns, so functions
/// that build large arrays (`range`, `arrayWithConstant`) could otherwise
/// allocate up to the profile's limit while executing. API queries are
/// interactive (10 MB results, 30 second deadline), so 1 GiB still leaves room
/// for aggregations. `max_threads` is deliberately not set: it would slow
/// legitimate queries without bounding memory any further.
const MAX_USER_QUERY_MEMORY_BYTES: u64 = 1 << 30;

/// How long the engine stays on a failover instance before trying the
/// primary again.
const PRIMARY_RETRY_AFTER: std::time::Duration = std::time::Duration::from_secs(30);

/// How long a primary health probe may take.
const PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// How long connecting to a ClickHouse instance may take.
const CONNECT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(5);

/// A single ClickHouse instance (connection + URL).
#[derive(Clone)]
struct Instance {
    http_client: reqwest::Client,
    url: String,
    user: Option<String>,
    password: Option<String>,
}

/// ClickHouse engine for OLAP queries.
///
/// When multiple instances are configured, queries are sent to the active
/// instance (starting with the primary). On connection failure the engine
/// automatically tries the next instance in order.
pub struct ClickHouseEngine {
    instances: Vec<Instance>,
    /// Index of the currently active instance (0 = primary).
    active: Arc<AtomicUsize>,
    /// When the engine last moved off the primary or last probed it. While on
    /// a failover instance, a background probe checks the primary's health
    /// every `primary_retry_after`, and traffic returns once it passes.
    failed_over_at: std::sync::Mutex<Option<std::time::Instant>>,
    /// Whether a primary health probe is running.
    probing: Arc<AtomicBool>,
    primary_retry_after: std::time::Duration,
    /// Database name for this chain (e.g., "tidx_4217" for chain 4217)
    database: String,
}

impl ClickHouseEngine {
    /// Create a new ClickHouse engine for the given chain.
    /// The primary URL comes from `config.url`; additional failover URLs
    /// come from `config.failover_urls`.
    pub fn new(config: &ClickHouseConfig, chain_id: u64) -> Result<Self> {
        let password = config.resolved_password()?;
        Self::with_credentials(
            config,
            &config.all_urls(),
            chain_id,
            config.user.clone(),
            password,
        )
    }

    /// An engine for API-only processes (`tidx serve`), connecting to
    /// `api_url` and as `api_user` when they are configured, such as a
    /// read-only replica and user.
    pub fn for_api(config: &ClickHouseConfig, chain_id: u64) -> Result<Self> {
        let (user, password) = config.api_credentials()?;
        Self::with_credentials(config, &config.api_urls()?, chain_id, user, password)
    }

    fn with_credentials(
        config: &ClickHouseConfig,
        urls: &[&str],
        chain_id: u64,
        user: Option<String>,
        password: Option<String>,
    ) -> Result<Self> {
        let database = config
            .database
            .clone()
            .unwrap_or_else(|| format!("tidx_{chain_id}"));

        let mut instances = Vec::new();
        for url in urls {
            instances.push(Self::make_instance(url, user.clone(), password.clone())?);
        }

        Ok(Self {
            instances,
            active: Arc::new(AtomicUsize::new(0)),
            failed_over_at: std::sync::Mutex::new(None),
            probing: Arc::new(AtomicBool::new(false)),
            primary_retry_after: PRIMARY_RETRY_AFTER,
            database,
        })
    }

    fn make_instance(
        url: &str,
        user: Option<String>,
        password: Option<String>,
    ) -> Result<Instance> {
        let http_client = reqwest::Client::builder()
            .pool_max_idle_per_host(4)
            // A host that drops packets fails over in seconds, not after the
            // kernel's connect timeout.
            .connect_timeout(CONNECT_TIMEOUT)
            // Credentials travel in custom headers that reqwest keeps across
            // hosts, so a redirect would hand them (and, for 307/308, the
            // SQL) to the Location host. A 3xx fails the query instead.
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| anyhow!("Failed to create HTTP client: {e}"))?;
        Ok(Instance {
            http_client,
            url: url.to_string(),
            user,
            password,
        })
    }

    /// Get the database name.
    pub fn database(&self) -> &str {
        &self.database
    }

    /// Execute a query and return results as JSON values.
    /// On connection failure the engine automatically retries with the next
    /// instance (failover). Only connection-level errors trigger failover;
    /// ClickHouse query errors (syntax, missing table, etc.) are returned
    /// immediately.
    pub async fn query(&self, sql: &str, signatures: &[&str]) -> Result<QueryResult> {
        let sql = Self::prepare_query(sql, signatures)?;
        self.execute_prepared_query(&sql, None).await
    }

    /// Execute SQL exactly as given, without timestamp-literal conversion or
    /// event CTEs: for statements wrapping a body that is already prepared.
    pub async fn execute_prepared(&self, sql: &str) -> Result<QueryResult> {
        self.execute_prepared_query(sql, None).await
    }

    /// Execute a public user query after applying signature rewrites, SQL
    /// validation, caller-provided timeout limits, and the per-query memory
    /// cap.
    pub async fn query_user(
        &self,
        sql: &str,
        signatures: &[&str],
        timeout_ms: u64,
        limit: i64,
    ) -> Result<QueryResult> {
        self.query_user_with_settings(sql, signatures, timeout_ms, limit, &[])
            .await
    }

    /// [`Self::query_user`] with extra ClickHouse settings appended to the
    /// request URL (e.g. output formatting for the tiered cold arm). Keys and
    /// values must be URL-safe tokens.
    pub async fn query_user_with_settings(
        &self,
        sql: &str,
        signatures: &[&str],
        timeout_ms: u64,
        limit: i64,
        settings: &[(&str, &str)],
    ) -> Result<QueryResult> {
        let sql = prepare_blocking(sql, signatures, move |sql, signatures| {
            let sql = Self::prepare_query(sql, signatures)?;
            validate_clickhouse_query(&sql)?;
            // The rewrite only re-renders the validated tree inside a wrapper and
            // fails unless its output parses back to that tree.
            let sql = hoist_set_operation_order_by_clickhouse(&sql)?;
            Self::wrap_user_query_with_limit(&sql, limit.clamp(1, HARD_LIMIT_MAX))
        })
        .await?;
        // The memory cap goes last so no caller setting can override it.
        let max_memory_usage = MAX_USER_QUERY_MEMORY_BYTES.to_string();
        let mut settings = settings.to_vec();
        settings.push(("max_memory_usage", &max_memory_usage));
        self.execute_prepared_query_with_settings(&sql, Some(timeout_ms), &settings)
            .await
    }

    pub async fn query_with_timeout(
        &self,
        sql: &str,
        signatures: &[&str],
        timeout_ms: u64,
    ) -> Result<QueryResult> {
        let sql = Self::prepare_query(sql, signatures)?;
        self.execute_prepared_query(&sql, Some(timeout_ms)).await
    }

    fn prepare_query(sql: &str, signatures: &[&str]) -> Result<String> {
        let sql = convert_timestamp_literals_clickhouse(sql, signatures);
        apply_event_signature_ctes_clickhouse(&sql, signatures)
    }

    fn wrap_user_query_with_limit(sql: &str, limit: i64) -> Result<String> {
        // The validator accepts `;` around a statement, which would end the
        // subquery early.
        let sql = trim_statement_delimiters(sql, &ClickHouseDialect {})?;
        // Always apply an outer LIMIT so the public API's row cap is enforced
        // even when the inner query omits LIMIT or requests a larger result set.
        Ok(format!("SELECT * FROM ({sql}) AS tidx_query LIMIT {limit}"))
    }

    async fn execute_prepared_query(
        &self,
        sql: &str,
        timeout_ms: Option<u64>,
    ) -> Result<QueryResult> {
        self.execute_prepared_query_with_settings(sql, timeout_ms, &[])
            .await
    }

    async fn execute_prepared_query_with_settings(
        &self,
        sql: &str,
        timeout_ms: Option<u64>,
        settings: &[(&str, &str)],
    ) -> Result<QueryResult> {
        let start = std::time::Instant::now();
        let n = self.instances.len();
        let active = self.active.load(Ordering::Relaxed);
        if active != 0 && self.primary_retry_due() {
            self.spawn_primary_probe();
        }
        let starting = active;

        for attempt in 0..n {
            let idx = (starting + attempt) % n;
            let inst = &self.instances[idx];

            match self.try_query(inst, sql, start, timeout_ms, settings).await {
                Ok(result) => {
                    if idx != active {
                        self.active.store(idx, Ordering::Relaxed);
                        if idx == 0 {
                            info!(
                                url = %inst.url,
                                database = %self.database,
                                "ClickHouse back on the primary instance"
                            );
                        } else {
                            self.mark_failed_over();
                            warn!(
                                url = %inst.url,
                                database = %self.database,
                                "ClickHouse failed over to instance {}",
                                idx
                            );
                        }
                    }
                    return Ok(result);
                }
                Err(e) if is_connection_error(&e) && attempt + 1 < n => {
                    error!(
                        url = %inst.url,
                        error = %e,
                        database = %self.database,
                        "ClickHouse instance unreachable, trying next"
                    );
                }
                Err(e) => return Err(e),
            }
        }

        Err(anyhow!("All ClickHouse instances unreachable"))
    }

    fn mark_failed_over(&self) {
        if let Ok(mut at) = self.failed_over_at.lock() {
            *at = Some(std::time::Instant::now());
        }
    }

    /// Check the primary in the background and switch back to it once it is
    /// healthy: ClickHouse's `/replicas_status` answers 200 only when the
    /// server is up and its replicated tables have caught up, so a replica
    /// that just restarted keeps serving nothing until it has the data. User
    /// queries keep going to the active instance meanwhile.
    fn spawn_primary_probe(&self) {
        if self.probing.swap(true, Ordering::AcqRel) {
            return;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            self.probing.store(false, Ordering::Release);
            return;
        };
        let primary = self.instances[0].clone();
        let active = Arc::clone(&self.active);
        let probing = Arc::clone(&self.probing);
        let database = self.database.clone();
        runtime.spawn(async move {
            let url = format!("{}/replicas_status", primary.url.trim_end_matches('/'));
            let mut req = primary.http_client.get(&url).timeout(PROBE_TIMEOUT);
            if let Some(user) = &primary.user {
                req = req.header("X-ClickHouse-User", user);
            }
            if let Some(password) = &primary.password {
                req = req.header("X-ClickHouse-Key", password);
            }
            match req.send().await {
                Ok(resp) if resp.status().is_success() => {
                    if active.swap(0, Ordering::Relaxed) != 0 {
                        info!(
                            url = %primary.url,
                            database = %database,
                            "ClickHouse back on the primary instance"
                        );
                    }
                }
                Ok(resp) => {
                    warn!(
                        url = %primary.url,
                        status = %resp.status(),
                        "ClickHouse primary not ready (replicas_status), staying on failover"
                    );
                }
                Err(e) => {
                    warn!(
                        url = %primary.url,
                        error = %e,
                        "ClickHouse primary still unreachable, staying on failover"
                    );
                }
            }
            probing.store(false, Ordering::Release);
        });
    }

    /// Whether to probe the primary again: once per `primary_retry_after`.
    fn primary_retry_due(&self) -> bool {
        let Ok(mut at) = self.failed_over_at.lock() else {
            return false;
        };
        let due = at.is_none_or(|t| t.elapsed() >= self.primary_retry_after);
        if due {
            *at = Some(std::time::Instant::now());
        }
        due
    }

    fn query_url(
        &self,
        inst: &Instance,
        timeout_ms: Option<u64>,
        settings: &[(&str, &str)],
    ) -> String {
        // union_default_mode: bare UNION behaves as UNION DISTINCT
        // (PostgreSQL semantics); ClickHouse otherwise rejects it.
        let mut url = format!(
            "{}/?database={}&default_format=JSONCompact&max_result_bytes={}&result_overflow_mode=throw&union_default_mode=DISTINCT",
            inst.url.trim_end_matches('/'),
            self.database,
            MAX_QUERY_RESULT_BYTES
        );
        if let Some(timeout_ms) = timeout_ms {
            let max_execution_time = timeout_ms.div_ceil(1000).max(1);
            url.push_str(&format!("&max_execution_time={max_execution_time}"));
        }
        for (key, value) in settings {
            url.push_str(&format!("&{key}={value}"));
        }
        // Tags the query in system.query_log; the tag is URL-safe.
        if let Some(tag) = crate::query::QueryTag::current() {
            url.push_str(&format!("&log_comment={}", tag.comment()));
        }
        url
    }

    async fn try_query(
        &self,
        inst: &Instance,
        sql: &str,
        start: std::time::Instant,
        timeout_ms: Option<u64>,
        settings: &[(&str, &str)],
    ) -> Result<QueryResult> {
        let url = self.query_url(inst, timeout_ms, settings);

        let request_timeout = timeout_ms.map(clickhouse_request_timeout);
        let mut req = inst.http_client.post(&url).body(sql.to_string());
        if let Some(timeout) = request_timeout {
            req = req.timeout(timeout);
        }
        if let Some(ref user) = inst.user {
            req = req.header("X-ClickHouse-User", user);
        }
        if let Some(ref password) = inst.password {
            req = req.header("X-ClickHouse-Key", password);
        }
        // Keep only this attempt alive on disconnect, not the failover loop.
        // The deadline covers both headers and body. Build the URL above so
        // the tag from the calling task is preserved.
        let json_response = if let (Some(timeout), Ok(permit)) = (
            request_timeout,
            crate::service::QUERY_PERMIT.try_with(Arc::clone),
        ) {
            let database = self.database.clone();
            let req = req.query(&[("cancel_http_readonly_queries_on_client_close", "1")]);
            tokio::spawn(async move {
                let _permit = permit;
                Self::read_query(req, Some(timeout), &database).await
            })
            .await??
        } else {
            Self::read_query(req, request_timeout, &self.database).await?
        };

        if json_response.trim().is_empty() {
            return Ok(QueryResult {
                columns: vec![],
                column_types: vec![],
                rows: vec![],
                row_count: 0,
                engine: Some("clickhouse".to_string()),
                query_time_ms: Some(start.elapsed().as_secs_f64() * 1000.0),
            });
        }

        let mut result = crate::query::query_cpu_task("ClickHouse response decoding", move || {
            parse_query_response(&json_response)
        })
        .await??;
        result.query_time_ms = Some(start.elapsed().as_secs_f64() * 1000.0);
        Ok(result)
    }

    async fn read_query(
        req: reqwest::RequestBuilder,
        request_timeout: Option<std::time::Duration>,
        database: &str,
    ) -> Result<String> {
        let send = req.send();
        let resp = if let Some(timeout) = request_timeout {
            tokio::time::timeout(timeout, send)
                .await
                .map_err(|_| timeout_error(timeout))?
                .map_err(|e| send_error(e, Some(timeout)))?
        } else {
            send.await.map_err(|e| send_error(e, None))?
        };

        let status = resp.status();
        if !status.is_success() {
            // ClickHouse sets this header on its own errors, so a 502 or 503
            // without it came from a proxy in front of the instance (Envoy,
            // chproxy) that could not reach it. It keeps the typed status
            // error for failover. A 504 stays a query error, like a client
            // timeout: the query may just be slow on every instance.
            let proxy_error = if matches!(
                status,
                reqwest::StatusCode::BAD_GATEWAY | reqwest::StatusCode::SERVICE_UNAVAILABLE
            ) && !resp.headers().contains_key("X-ClickHouse-Exception-Code")
            {
                resp.error_for_status_ref().err()
            } else {
                None
            };
            let error_text = match read_limited_response(resp).await {
                Ok(text) => text,
                // A proxy body that hits the client deadline is a timeout,
                // which must not fail over, so keep it over the proxy's
                // status. Other body errors keep the status.
                Err(e)
                    if proxy_error.is_some()
                        && e.downcast_ref::<reqwest::Error>()
                            .is_some_and(reqwest::Error::is_timeout) =>
                {
                    return Err(e);
                }
                Err(_) => String::new(),
            };
            // Debug-formatted: the body is the server's text and may hold
            // line breaks or control characters.
            debug!(error = ?error_text, database = %database, "ClickHouse query failed");
            if let Some(e) = proxy_error {
                let msg = format!(
                    "ClickHouse proxy returned {status}: {}",
                    sanitize_server_error(&error_text)
                );
                return Err(anyhow::Error::new(e.without_url()).context(msg));
            }
            return Err(anyhow!(
                "ClickHouse query failed: {}",
                sanitize_server_error(&error_text)
            ));
        }

        read_limited_response(resp).await
    }

    /// Return the URL of the currently active instance (for observability).
    pub fn active_url(&self) -> &str {
        let idx = self.active.load(Ordering::Relaxed);
        &self.instances[idx].url
    }

    /// Return the number of configured instances.
    pub fn instance_count(&self) -> usize {
        self.instances.len()
    }
}

fn clickhouse_request_timeout(timeout_ms: u64) -> std::time::Duration {
    // Wide margin past the server's max_execution_time so its precise
    // TIMEOUT_EXCEEDED error normally arrives before the client deadline.
    std::time::Duration::from_millis(
        timeout_ms
            .div_ceil(1000)
            .max(1)
            .saturating_mul(1000)
            .saturating_add(1000),
    )
}

/// Error for a client-side deadline expiry: a slow query, not an
/// unreachable instance.
fn timeout_error(timeout: std::time::Duration) -> anyhow::Error {
    anyhow!(
        "ClickHouse request timed out after {}ms",
        timeout.as_millis()
    )
}

/// ClickHouse's error text for a failed query, without the server version it
/// appends and sanitized like PostgreSQL error messages.
///
/// Only the head of the body is scanned: the result keeps 500 bytes anyway,
/// and a failed query's body can be megabytes. The error code name at the end
/// (such as `(TIMEOUT_EXCEEDED)`) is kept even when the message is cut, since
/// clients classify errors by it.
fn sanitize_server_error(text: &str) -> String {
    const HEAD: usize = 4096;
    let text = text.trim();
    let code = {
        let mut start = text.len().saturating_sub(256);
        while !text.is_char_boundary(start) {
            start += 1;
        }
        regex_lite::Regex::new(r"\(([A-Z][A-Z0-9_]{2,})\)\s*(\(version [^()]*(\([^()]*\))?\))?$")
            .ok()
            .and_then(|re| re.captures(&text[start..]))
            .map(|c| c[1].to_string())
    };
    let mut end = text.len().min(HEAD);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    let head = &text[..end];
    let head = regex_lite::Regex::new(r"\s*\(version [^()]*(\([^()]*\))?\)")
        .map(|re| re.replace_all(head, "").into_owned())
        .unwrap_or_else(|_| head.to_string());
    let mut sanitized = crate::service::sanitize_db_error(&head);
    if let Some(code) = code {
        let code = format!("({code})");
        if !sanitized.trim_end().ends_with(&code) {
            sanitized.push(' ');
            sanitized.push_str(&code);
        }
    }
    sanitized
}

/// Wrap a reqwest send failure, keeping the typed source so
/// [`is_connection_error`] can classify it precisely. The request URL (host,
/// port, database and settings) is left out of the message.
fn send_error(e: reqwest::Error, timeout: Option<std::time::Duration>) -> anyhow::Error {
    let e = e.without_url();
    let msg = if e.is_timeout() {
        match timeout {
            Some(t) => format!("ClickHouse request timed out after {}ms", t.as_millis()),
            None => "ClickHouse request timed out".to_string(),
        }
    } else {
        format!("ClickHouse HTTP request failed: {e}")
    };
    anyhow::Error::new(e).context(msg)
}

/// Body of a ClickHouse `JSONCompact` response. Statistics are ignored.
#[derive(serde::Deserialize)]
struct CompactResponse {
    #[serde(default)]
    meta: Vec<ColumnMeta>,
    #[serde(default)]
    data: Vec<Vec<serde_json::Value>>,
    /// Set when the query failed after the server had sent the headers and,
    /// with `http_write_exception_in_output_format`, wrote the error into the
    /// 200 response next to the rows streamed so far.
    #[serde(default)]
    exception: Option<String>,
}

#[derive(serde::Deserialize)]
struct ColumnMeta {
    name: String,
    #[serde(rename = "type", default)]
    ty: String,
}

/// Parses a non-empty `JSONCompact` response body. Rows are arrays in column
/// order, so cells are kept as parsed instead of being looked up by name.
#[doc(hidden)]
pub fn parse_query_response(body: &str) -> Result<QueryResult> {
    let mut response: CompactResponse = serde_json::from_str(body)
        .map_err(|e| anyhow!("Failed to parse ClickHouse JSON response: {e}"))?;
    // The rows are partial, so a mid-stream failure must not read as success.
    if let Some(exception) = &response.exception {
        return Err(anyhow!(
            "ClickHouse query failed: {}",
            sanitize_server_error(exception)
        ));
    }
    wide_integers::restore(body, &mut response)?;
    let (columns, column_types) = response
        .meta
        .into_iter()
        .map(|column| (column.name, column.ty))
        .unzip();
    Ok(QueryResult {
        columns,
        column_types,
        row_count: response.data.len(),
        rows: response.data,
        engine: Some("clickhouse".to_string()),
        query_time_ms: None,
    })
}

async fn read_limited_response(mut resp: reqwest::Response) -> Result<String> {
    let mut body = Vec::new();

    while let Some(chunk) = resp
        .chunk()
        .await
        .map_err(|e| anyhow::Error::new(e).context("Failed to read response"))?
    {
        if body.len().saturating_add(chunk.len()) > MAX_QUERY_RESULT_BYTES {
            return Err(anyhow!(
                "ClickHouse response exceeded {} bytes",
                MAX_QUERY_RESULT_BYTES
            ));
        }
        body.extend_from_slice(&chunk);
    }

    String::from_utf8(body).map_err(|e| anyhow!("ClickHouse response was not valid UTF-8: {e}"))
}

/// Returns true for instance-specific transport failures, but not client
/// timeouts or query-level errors that would recur on another instance.
///
/// Only the typed [`reqwest::Error`] counts: every transport error keeps it
/// (see [`send_error`]), and so does a proxy's 502 or 503 (see
/// `read_query`), while the text of a server error echoes caller literals,
/// so matching on it would let a query force a failover.
pub(crate) fn is_connection_error(err: &anyhow::Error) -> bool {
    err.downcast_ref::<reqwest::Error>()
        .is_some_and(|e| e.is_connect() || !e.is_timeout())
}

/// Query result from ClickHouse.
#[derive(Debug, Clone)]
pub struct QueryResult {
    pub columns: Vec<String>,
    /// ClickHouse type per column (JSON `meta`), e.g. `Int64`, `Nullable(String)`.
    pub column_types: Vec<String>,
    pub rows: Vec<Vec<serde_json::Value>>,
    pub row_count: usize,
    pub engine: Option<String>,
    pub query_time_ms: Option<f64>,
}

#[cfg(test)]
mod tests {
    #[test]
    fn sanitize_server_error_keeps_code_of_long_messages() {
        let body = format!(
            "Code: 159. DB::Exception: Timeout exceeded: {} (TIMEOUT_EXCEEDED) (version 24.8.1.1 (official build))",
            "x".repeat(20_000)
        );
        let out = sanitize_server_error(&body);
        assert!(out.len() < 600, "{}", out.len());
        assert!(out.ends_with("(TIMEOUT_EXCEEDED)"), "{out}");
        assert!(!out.contains("version"), "{out}");

        let short = "Code: 62. DB::Exception: Syntax error (SYNTAX_ERROR) (version 24.8.1.1 (official build))";
        assert_eq!(
            sanitize_server_error(short),
            "Code: 62. DB::Exception: Syntax error (SYNTAX_ERROR)"
        );

        let echoed = format!(
            "Code: 159. DB::Exception: (TIMEOUT_EXCEEDED) {} (TIMEOUT_EXCEEDED) (version 24.8.1.1 (official build))",
            "x".repeat(20_000)
        );
        let out = sanitize_server_error(&echoed);
        assert!(out.ends_with("(TIMEOUT_EXCEEDED)"), "{out}");
    }

    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn read_request(stream: &mut tokio::net::TcpStream) -> String {
        let mut request = Vec::new();
        let mut buf = [0; 1024];
        loop {
            let read = stream.read(&mut buf).await.unwrap();
            if read == 0 {
                break;
            }
            request.extend_from_slice(&buf[..read]);

            let Some(header_end) = request.windows(4).position(|w| w == b"\r\n\r\n") else {
                continue;
            };
            let headers = String::from_utf8_lossy(&request[..header_end]);
            let content_length = headers
                .lines()
                .find_map(|line| {
                    let (name, value) = line.split_once(':')?;
                    name.eq_ignore_ascii_case("content-length")
                        .then(|| value.trim().parse::<usize>().ok())
                        .flatten()
                })
                .unwrap_or(0);
            if request.len() >= header_end + 4 + content_length {
                break;
            }
        }
        String::from_utf8_lossy(&request).into_owned()
    }

    async fn serve_once(listener: tokio::net::TcpListener, response: Vec<u8>) {
        let (mut stream, _) = listener.accept().await.unwrap();
        read_request(&mut stream).await;
        stream.write_all(&response).await.unwrap();
        stream.shutdown().await.unwrap();
    }

    #[test]
    fn test_sanitize_server_error_drops_version_and_paths() {
        let text = "Code: 47. DB::Exception: Unknown expression identifier `nope`. \
                    (UNKNOWN_IDENTIFIER) (version 26.11.8.18 (official build))\n";
        assert_eq!(
            sanitize_server_error(text),
            "Code: 47. DB::Exception: Unknown expression identifier `nope`. (UNKNOWN_IDENTIFIER)"
        );
        let text = "Code: 107. DB::Exception: File /var/lib/clickhouse/x.bin doesn't exist. \
                    (FILE_DOESNT_EXIST) (version 24.8.4.13)";
        assert_eq!(
            sanitize_server_error(text),
            "Code: 107. DB::Exception: File [path] doesn't exist. (FILE_DOESNT_EXIST)"
        );
    }

    #[test]
    fn test_is_connection_error() {
        // Server error text echoes caller literals, so it must never classify
        // as a transport failure.
        for marker in [
            "connection refused",
            "Connection refused",
            "connect error",
            "dns error",
        ] {
            let err = anyhow!(
                "ClickHouse query failed: Code: 395. DB::Exception: {marker}: while executing \
                 'FUNCTION throwIf(1 :: 0, '{marker}' :: 1) -> throwIf(1, '{marker}')'. \
                 (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)"
            );
            assert!(!is_connection_error(&err), "{marker}");
        }

        let query_err =
            anyhow!("ClickHouse query failed: Code: 60. DB::Exception: Table logs doesn't exist");
        assert!(!is_connection_error(&query_err));

        let timeout_err = timeout_error(std::time::Duration::from_secs(2));
        assert!(!is_connection_error(&timeout_err));
    }

    #[test]
    fn test_exception_in_ok_response_is_an_error() {
        let exception = "Code: 159. DB::Exception: Timeout exceeded: elapsed 1.2 seconds, maximum: 1. \
                         (TIMEOUT_EXCEEDED) (version 25.8.1.1 (official build))";
        for data in ["[[1],[2]]", "[]"] {
            let body = format!(
                r#"{{"meta":[{{"name":"n","type":"UInt8"}}],"data":{data},"rows":0,"exception":"{exception}"}}"#
            );
            let err = parse_query_response(&body).unwrap_err();
            assert_eq!(
                err.to_string(),
                "ClickHouse query failed: Code: 159. DB::Exception: Timeout exceeded: elapsed 1.2 seconds, maximum: 1. (TIMEOUT_EXCEEDED)"
            );
            assert!(!is_connection_error(&err), "got: {err:#}");
        }
    }

    #[tokio::test]
    async fn test_connect_failure_is_connection_error() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let e = reqwest::Client::new()
            .post(format!("http://{addr}/"))
            .timeout(std::time::Duration::from_secs(1))
            .send()
            .await
            .expect_err("connect must fail");
        let err = send_error(e, None);
        assert!(is_connection_error(&err), "got: {err:#}");
    }

    #[tokio::test]
    async fn test_reset_connection_is_connection_error() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            drop(stream);
        });

        let e = reqwest::Client::new()
            .post(format!("http://{addr}/"))
            .body("SELECT 1")
            .send()
            .await
            .expect_err("send must fail");
        let err = send_error(e, None);
        assert!(is_connection_error(&err), "got: {err:#}");
    }

    #[tokio::test]
    async fn test_malformed_response_fails_over() {
        let primary = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let primary_url = format!("http://{}", primary.local_addr().unwrap());
        let primary_task = tokio::spawn(serve_once(primary, b"HTTP/1.1 nope\r\n\r\n".to_vec()));

        let secondary = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let secondary_url = format!("http://{}", secondary.local_addr().unwrap());
        let body = r#"{"meta":[{"name":"n","type":"UInt8"}],"data":[[1]],"rows":1}"#;
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let secondary_task = tokio::spawn(serve_once(secondary, response.into_bytes()));

        let config = ClickHouseConfig {
            enabled: true,
            url: primary_url,
            failover_urls: vec![secondary_url.clone()],
            database: Some("default".to_string()),
            ..Default::default()
        };
        let engine = ClickHouseEngine::new(&config, 4217).unwrap();
        let result = engine.query("SELECT 1 AS n", &[]).await.unwrap();

        assert_eq!(result.rows, vec![vec![serde_json::json!(1)]]);
        assert_eq!(engine.active_url(), secondary_url);
        primary_task.await.unwrap();
        secondary_task.await.unwrap();
    }

    fn ok_response() -> Vec<u8> {
        let body = r#"{"meta":[{"name":"n","type":"UInt8"}],"data":[[1]],"rows":1}"#;
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        )
        .into_bytes()
    }

    /// Serves one response per connection, in order, returning the request
    /// lines it saw.
    fn serve_each(
        listener: tokio::net::TcpListener,
        responses: Vec<Vec<u8>>,
    ) -> tokio::task::JoinHandle<Vec<String>> {
        tokio::spawn(async move {
            let mut seen = Vec::new();
            for response in responses {
                let (mut stream, _) = listener.accept().await.unwrap();
                let request = read_request(&mut stream).await;
                seen.push(request.lines().next().unwrap_or_default().to_string());
                stream.write_all(&response).await.unwrap();
                stream.shutdown().await.unwrap();
            }
            seen
        })
    }

    async fn wait_for_active(engine: &ClickHouseEngine, url: &str) -> bool {
        for _ in 0..100 {
            if engine.active_url() == url {
                return true;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        false
    }

    #[tokio::test]
    async fn test_fails_back_once_primary_reports_healthy() {
        // The primary fails the first query, then passes /replicas_status and
        // serves the next query. User queries never probe the primary.
        let primary = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let primary_url = format!("http://{}", primary.local_addr().unwrap());
        let primary_task = serve_each(
            primary,
            vec![
                b"HTTP/1.1 nope\r\n\r\n".to_vec(),
                b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\nConnection: close\r\n\r\nOk.\n".to_vec(),
                ok_response(),
            ],
        );
        let secondary = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let secondary_url = format!("http://{}", secondary.local_addr().unwrap());
        let secondary_task = serve_each(secondary, vec![ok_response(), ok_response()]);

        let config = ClickHouseConfig {
            enabled: true,
            url: primary_url.clone(),
            failover_urls: vec![secondary_url.clone()],
            database: Some("default".to_string()),
            ..Default::default()
        };
        let mut engine = ClickHouseEngine::new(&config, 4217).unwrap();
        engine.primary_retry_after = std::time::Duration::ZERO;

        engine.query("SELECT 1 AS n", &[]).await.unwrap();
        assert_eq!(engine.active_url(), secondary_url);
        // Due for a probe: it runs in the background while this query stays
        // on the failover instance.
        engine.query("SELECT 1 AS n", &[]).await.unwrap();
        assert!(wait_for_active(&engine, &primary_url).await);
        engine.query("SELECT 1 AS n", &[]).await.unwrap();

        let primary_requests = primary_task.await.unwrap();
        assert!(primary_requests[1].starts_with("GET /replicas_status"));
        assert_eq!(secondary_task.await.unwrap().len(), 2);
    }

    #[tokio::test]
    async fn test_query_error_text_does_not_fail_over() {
        // ClickHouse echoes caller literals in its error text, so a failing
        // statement must not replay on the failover instance.
        let body = "Code: 395. DB::Exception: connection refused: while executing 'FUNCTION \
                    throwIf(1 :: 0, 'connection refused' :: 1)'. \
                    (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO) (version 24.8.1.1)";
        let primary_response = format!(
            "HTTP/1.1 500 Internal Server Error\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let primary = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let primary_url = format!("http://{}", primary.local_addr().unwrap());
        let primary_task = tokio::spawn(serve_once(primary, primary_response.into_bytes()));

        let secondary = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let secondary_url = format!("http://{}", secondary.local_addr().unwrap());
        // Would answer if the query were replayed.
        let secondary_task = tokio::spawn(serve_once(secondary, ok_response()));

        let config = ClickHouseConfig {
            enabled: true,
            url: primary_url.clone(),
            failover_urls: vec![secondary_url],
            database: Some("default".to_string()),
            ..Default::default()
        };
        let engine = ClickHouseEngine::new(&config, 4217).unwrap();
        let err = engine.query("SELECT 1 AS n", &[]).await.unwrap_err();

        assert!(!is_connection_error(&err), "got: {err:#}");
        assert!(
            err.to_string()
                .ends_with("(FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)")
        );
        assert_eq!(engine.active_url(), primary_url);
        primary_task.await.unwrap();
        // The stub finishes only once it has accepted a connection.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(
            !secondary_task.is_finished(),
            "failover instance must not receive the query"
        );
        secondary_task.abort();
    }

    /// Sends one query to a primary that answers `primary_response` and
    /// returns whether it was replayed on the failover instance.
    async fn fails_over_on(primary_response: Vec<u8>) -> bool {
        let primary = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let primary_url = format!("http://{}", primary.local_addr().unwrap());
        let primary_task = tokio::spawn(serve_once(primary, primary_response));
        let secondary = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let secondary_url = format!("http://{}", secondary.local_addr().unwrap());
        let secondary_task = tokio::spawn(serve_once(secondary, ok_response()));

        let config = ClickHouseConfig {
            enabled: true,
            url: primary_url,
            failover_urls: vec![secondary_url.clone()],
            database: Some("default".to_string()),
            ..Default::default()
        };
        let engine = ClickHouseEngine::new(&config, 4217).unwrap();
        let result = engine.query("SELECT 1 AS n", &[]).await;
        primary_task.await.unwrap();
        // The stub finishes only once it has accepted a connection.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        let failed_over = secondary_task.is_finished();
        secondary_task.abort();

        assert_eq!(result.is_ok(), failed_over, "{result:?}");
        assert_eq!(engine.active_url() == secondary_url, failed_over);
        failed_over
    }

    #[tokio::test]
    async fn test_proxy_errors_fail_over() {
        // Envoy's answer when the instance behind it refuses connections.
        let body = "upstream connect error or disconnect/reset before headers. \
                    reset reason: connection failure";
        for status in ["502 Bad Gateway", "503 Service Unavailable"] {
            let response = format!(
                "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            assert!(fails_over_on(response.into_bytes()).await, "{status}");
        }
        // A body the client cannot read as text still leaves the status.
        let mut response =
            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 2\r\nConnection: close\r\n\r\n"
                .to_vec();
        response.extend_from_slice(&[0xff, 0xfe]);
        assert!(fails_over_on(response).await, "503 with a non-UTF-8 body");
    }

    #[tokio::test]
    async fn test_proxy_error_with_stalled_body_does_not_fail_over() {
        // The proxy sends its 503 headers, then stalls the body past the
        // client deadline: that is a timeout, not an unreachable instance.
        let primary = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let primary_url = format!("http://{}", primary.local_addr().unwrap());
        let primary_task = tokio::spawn(async move {
            let (mut stream, _) = primary.accept().await.unwrap();
            read_request(&mut stream).await;
            stream
                .write_all(
                    b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 64\r\n\r\nupstream",
                )
                .await
                .unwrap();
            tokio::time::sleep(std::time::Duration::from_secs(10)).await;
        });
        let secondary = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let secondary_url = format!("http://{}", secondary.local_addr().unwrap());
        // Would answer if the query were replayed.
        let secondary_task = tokio::spawn(serve_once(secondary, ok_response()));

        let config = ClickHouseConfig {
            enabled: true,
            url: primary_url.clone(),
            failover_urls: vec![secondary_url],
            database: Some("default".to_string()),
            ..Default::default()
        };
        let engine = ClickHouseEngine::new(&config, 4217).unwrap();
        let err = engine
            .execute_prepared_query_with_settings("SELECT 1 AS n", Some(1), &[])
            .await
            .unwrap_err();

        assert!(!is_connection_error(&err), "{err:#}");
        assert_eq!(engine.active_url(), primary_url);
        // The stub finishes only once it has accepted a connection.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(
            !secondary_task.is_finished(),
            "failover instance must not receive the query"
        );
        secondary_task.abort();
        primary_task.abort();
    }

    #[tokio::test]
    async fn test_clickhouse_errors_and_gateway_timeouts_do_not_fail_over() {
        // ClickHouse's own 503 carries its exception header, and a proxy's
        // 504 may come from a query that is slow on every instance.
        let body = "Code: 439. DB::Exception: Cannot schedule a task: cannot allocate thread. \
                    (CANNOT_SCHEDULE_TASK) (version 24.8.1.1)";
        let clickhouse_unavailable = format!(
            "HTTP/1.1 503 Service Unavailable\r\nX-ClickHouse-Exception-Code: 439\r\n\
             Content-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let body = "upstream request timeout";
        let gateway_timeout = format!(
            "HTTP/1.1 504 Gateway Timeout\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        for response in [clickhouse_unavailable, gateway_timeout] {
            let status = response.lines().next().unwrap_or_default().to_string();
            assert!(!fails_over_on(response.into_bytes()).await, "{status}");
        }
    }

    #[tokio::test]
    async fn test_redirect_is_not_followed() {
        let target = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let target_url = format!("http://{}/", target.local_addr().unwrap());
        // Would answer if the redirect were followed.
        let target_task = tokio::spawn(serve_once(target, ok_response()));

        let origin = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin_url = format!("http://{}", origin.local_addr().unwrap());
        let redirect = format!(
            "HTTP/1.1 307 Temporary Redirect\r\nLocation: {target_url}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
        );
        let origin_task = tokio::spawn(serve_once(origin, redirect.into_bytes()));

        let config = ClickHouseConfig {
            enabled: true,
            url: origin_url,
            database: Some("default".to_string()),
            user: Some("default".to_string()),
            ..Default::default()
        };
        let engine = ClickHouseEngine::new(&config, 4217).unwrap();
        let err = engine.query("SELECT 1 AS n", &[]).await.unwrap_err();

        assert!(
            err.to_string().starts_with("ClickHouse query failed"),
            "{err:#}"
        );
        origin_task.await.unwrap();
        // The stub finishes only once it has accepted a connection.
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert!(
            !target_task.is_finished(),
            "redirect target must not receive a connection"
        );
        target_task.abort();
    }

    #[tokio::test]
    async fn test_stays_on_failover_while_primary_lags() {
        let primary = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let primary_url = format!("http://{}", primary.local_addr().unwrap());
        let primary_task = serve_each(
            primary,
            vec![
                b"HTTP/1.1 nope\r\n\r\n".to_vec(),
                b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    .to_vec(),
            ],
        );
        let secondary = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let secondary_url = format!("http://{}", secondary.local_addr().unwrap());
        let secondary_task =
            serve_each(secondary, vec![ok_response(), ok_response(), ok_response()]);

        let config = ClickHouseConfig {
            enabled: true,
            url: primary_url,
            failover_urls: vec![secondary_url.clone()],
            database: Some("default".to_string()),
            ..Default::default()
        };
        let mut engine = ClickHouseEngine::new(&config, 4217).unwrap();
        engine.primary_retry_after = std::time::Duration::ZERO;

        engine.query("SELECT 1 AS n", &[]).await.unwrap();
        engine.query("SELECT 1 AS n", &[]).await.unwrap();
        // The lagging primary's probe has answered by the time it closes.
        primary_task.await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        engine.query("SELECT 1 AS n", &[]).await.unwrap();
        assert_eq!(engine.active_url(), secondary_url);
        secondary_task.await.unwrap();
    }

    #[tokio::test]
    async fn test_truncated_response_body_fails_over() {
        let primary = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let primary_url = format!("http://{}", primary.local_addr().unwrap());
        let primary_task = tokio::spawn(async move {
            let (mut stream, _) = primary.accept().await.unwrap();
            read_request(&mut stream).await;
            stream
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n\
                      Content-Length: 1024\r\nConnection: close\r\n\r\n{\"meta\":",
                )
                .await
                .unwrap();
            stream.shutdown().await.unwrap();
        });

        let secondary = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let secondary_url = format!("http://{}", secondary.local_addr().unwrap());
        let body = r#"{"meta":[{"name":"n","type":"UInt8"}],"data":[[1]],"rows":1}"#;
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let secondary_task = tokio::spawn(serve_once(secondary, response.into_bytes()));

        let config = ClickHouseConfig {
            enabled: true,
            url: primary_url,
            failover_urls: vec![secondary_url.clone()],
            database: Some("default".to_string()),
            ..Default::default()
        };
        let engine = ClickHouseEngine::new(&config, 4217).unwrap();
        let result = engine.query("SELECT 1 AS n", &[]).await.unwrap();

        assert_eq!(result.rows, vec![vec![serde_json::json!(1)]]);
        assert_eq!(engine.active_url(), secondary_url);
        primary_task.await.unwrap();
        secondary_task.await.unwrap();
    }

    #[test]
    fn test_clickhouse_request_timeout_exceeds_server_timeout() {
        assert_eq!(
            clickhouse_request_timeout(1_001),
            std::time::Duration::from_secs(3)
        );
        assert_eq!(
            clickhouse_request_timeout(100),
            std::time::Duration::from_secs(2)
        );
    }

    #[test]
    fn test_engine_single_instance() {
        let config = ClickHouseConfig {
            enabled: true,
            url: "http://clickhouse-1:8123".to_string(),
            failover_urls: vec![],
            database: None,
            ..Default::default()
        };

        let engine = ClickHouseEngine::new(&config, 4217).unwrap();
        assert_eq!(engine.instance_count(), 1);
        assert_eq!(engine.active_url(), "http://clickhouse-1:8123");
    }

    #[test]
    fn test_engine_multiple_instances() {
        let config = ClickHouseConfig {
            enabled: true,
            url: "http://clickhouse-1:8123".to_string(),
            failover_urls: vec!["http://clickhouse-2:8123".to_string()],
            database: None,
            ..Default::default()
        };

        let engine = ClickHouseEngine::new(&config, 4217).unwrap();
        assert_eq!(engine.instance_count(), 2);
        assert_eq!(engine.active_url(), "http://clickhouse-1:8123");
    }

    #[test]
    fn test_engine_database_override() {
        let config = ClickHouseConfig {
            enabled: true,
            url: "http://clickhouse-1:8123".to_string(),
            failover_urls: vec![],
            database: Some("custom_db".to_string()),
            ..Default::default()
        };

        let engine = ClickHouseEngine::new(&config, 4217).unwrap();
        assert_eq!(engine.database(), "custom_db");
    }

    #[test]
    fn test_engine_database_default() {
        let config = ClickHouseConfig {
            enabled: true,
            url: "http://clickhouse-1:8123".to_string(),
            failover_urls: vec![],
            database: None,
            ..Default::default()
        };

        let engine = ClickHouseEngine::new(&config, 4217).unwrap();
        assert_eq!(engine.database(), "tidx_4217");
    }

    #[test]
    fn test_prepare_query_merges_signature_cte_with_user_cte() {
        let sql = ClickHouseEngine::prepare_query(
            r#"WITH recent AS (SELECT * FROM transfer WHERE block_num > 10) SELECT * FROM recent"#,
            &["Transfer(address indexed from, address indexed to, uint256 value)"],
        )
        .unwrap();

        assert!(sql.starts_with("WITH Transfer AS ("));
        assert!(sql.contains("), recent AS ("));
        assert_eq!(sql.matches("WITH ").count(), 1);
        assert!(validate_clickhouse_query(&sql).is_ok(), "got: {sql}");
    }

    #[test]
    fn test_prepare_query_rejects_signature_cte_collision() {
        let err = ClickHouseEngine::prepare_query(
            "WITH Transfer AS (SELECT * FROM logs) SELECT * FROM Transfer",
            &["Transfer(address indexed from, address indexed to, uint256 value)"],
        )
        .unwrap_err();

        assert!(err.to_string().contains("conflicts"));
    }

    #[test]
    fn test_internal_query_url_omits_timeout() {
        let config = ClickHouseConfig {
            enabled: true,
            url: "http://clickhouse-1:8123".to_string(),
            failover_urls: vec![],
            database: None,
            ..Default::default()
        };

        let engine = ClickHouseEngine::new(&config, 4217).unwrap();
        let url = engine.query_url(&engine.instances[0], None, &[]);

        assert_eq!(
            url,
            "http://clickhouse-1:8123/?database=tidx_4217&default_format=JSONCompact&max_result_bytes=10485760&result_overflow_mode=throw&union_default_mode=DISTINCT"
        );
        assert!(!url.contains("max_execution_time"));
    }

    #[test]
    fn test_user_query_url_sets_ceiled_timeout_seconds() {
        let config = ClickHouseConfig {
            enabled: true,
            url: "http://clickhouse-1:8123".to_string(),
            failover_urls: vec![],
            database: None,
            ..Default::default()
        };

        let engine = ClickHouseEngine::new(&config, 4217).unwrap();
        let url = engine.query_url(&engine.instances[0], Some(1_001), &[]);

        assert_eq!(
            url,
            "http://clickhouse-1:8123/?database=tidx_4217&default_format=JSONCompact&max_result_bytes=10485760&result_overflow_mode=throw&union_default_mode=DISTINCT&max_execution_time=2"
        );
    }

    #[tokio::test]
    async fn test_memory_cap_applies_to_user_queries_only() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let body = r#"{"meta":[{"name":"n","type":"UInt8"}],"data":[[1]],"rows":1}"#;
        let response = format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        // Answers three requests and returns the request target of each.
        let server = tokio::spawn(async move {
            let mut targets = Vec::new();
            for _ in 0..3 {
                let (mut stream, _) = listener.accept().await.unwrap();
                let request = read_request(&mut stream).await;
                stream.write_all(response.as_bytes()).await.unwrap();
                stream.shutdown().await.unwrap();
                targets.push(request.split_whitespace().nth(1).unwrap().to_string());
            }
            targets
        });

        let config = ClickHouseConfig {
            enabled: true,
            url,
            failover_urls: vec![],
            database: None,
            ..Default::default()
        };
        let engine = ClickHouseEngine::new(&config, 4217).unwrap();
        let sql = "SELECT 1 AS n";
        // A public API query, a tiered cold-arm query, and an internal query.
        engine.query_user(sql, &[], 1_001, 10).await.unwrap();
        engine
            .query_user_with_settings(sql, &[], 1_001, 10, &[("date_time_output_format", "iso")])
            .await
            .unwrap();
        engine.query(sql, &[]).await.unwrap();

        let base = "/?database=tidx_4217&default_format=JSONCompact&max_result_bytes=10485760&result_overflow_mode=throw&union_default_mode=DISTINCT";
        let cap = format!("max_memory_usage={MAX_USER_QUERY_MEMORY_BYTES}");
        assert_eq!(
            server.await.unwrap(),
            [
                format!("{base}&max_execution_time=2&{cap}"),
                format!("{base}&max_execution_time=2&date_time_output_format=iso&{cap}"),
                base.to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn disconnected_clickhouse_query_keeps_its_permit() {
        use crate::service::QUERY_PERMIT;
        use std::time::Duration;

        let Ok(url) = std::env::var("CLICKHOUSE_URL") else {
            return;
        };
        let engine = ClickHouseEngine::new(
            &ClickHouseConfig {
                enabled: true,
                url,
                database: Some("default".to_string()),
                ..Default::default()
            },
            1,
        )
        .unwrap();
        let permits = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = Arc::new(permits.clone().acquire_owned().await.unwrap());
        let mut query = Box::pin(QUERY_PERMIT.scope(
            permit,
            engine.execute_prepared_query_with_settings(
                "SELECT sleep(1)",
                Some(5000),
                &[("query_id", "tidx_disconnect_regression")],
            ),
        ));
        // Drop only after ClickHouse has actually started the statement.
        let active = async {
            loop {
                let rows = engine.query(
                    "SELECT 1 FROM system.processes WHERE query_id = 'tidx_disconnect_regression'", &[]
                ).await.unwrap();
                if rows.row_count == 1 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        };
        tokio::select! {
            result = &mut query => panic!("query finished before disconnect: {result:?}"),
            result = tokio::time::timeout(Duration::from_secs(3), active) => result.unwrap(),
        }
        drop(query);
        assert!(
            tokio::time::timeout(Duration::from_millis(150), permits.acquire())
                .await
                .is_err()
        );
        let _next = tokio::time::timeout(Duration::from_secs(3), permits.acquire())
            .await
            .unwrap()
            .unwrap();
    }

    #[tokio::test]
    async fn test_client_timeout_is_not_a_connection_error() {
        let url =
            std::env::var("CLICKHOUSE_URL").unwrap_or_else(|_| "http://localhost:8123".to_string());
        let config = ClickHouseConfig {
            enabled: true,
            url,
            failover_urls: vec![],
            database: Some("default".to_string()),
            ..Default::default()
        };
        let engine = ClickHouseEngine::new(&config, 4217).unwrap();

        // Skip when ClickHouse is unavailable (e.g. CI's unit-test job runs
        // without services); `make test` boots ClickHouse and runs the full
        // suite, so integration runs still exercise this.
        if engine.query("SELECT 1", &[]).await.is_err() {
            println!("ClickHouse not available, skipping test");
            return;
        }

        // The trailing setting overrides the server timeout to 30s, so the
        // 2s client deadline reliably fires first (as when the server-side
        // check overshoots in production).
        let err = engine
            .execute_prepared_query_with_settings(
                "SELECT sleep(3)",
                Some(1_000),
                &[("max_execution_time", "30")],
            )
            .await
            .expect_err("query must exceed the client deadline");

        // A slow query is a timeout, not an unreachable instance; classifying
        // it as a connection error burns failover retries.
        assert!(
            !is_connection_error(&err),
            "client timeout misclassified as connection error: {err}"
        );
    }

    #[test]
    fn test_wrap_user_query_with_limit_caps_public_results() {
        let sql = ClickHouseEngine::wrap_user_query_with_limit(
            "SELECT num, hash FROM blocks ORDER BY num DESC LIMIT 5000",
            100,
        )
        .unwrap();

        assert_eq!(
            sql,
            "SELECT * FROM (SELECT num, hash FROM blocks ORDER BY num DESC LIMIT 5000) AS tidx_query LIMIT 100"
        );
    }

    #[test]
    fn test_wrap_user_query_with_limit_cuts_statement_delimiters() {
        for sql in ["SELECT num FROM blocks;", " ; SELECT num FROM blocks ;; "] {
            assert_eq!(
                ClickHouseEngine::wrap_user_query_with_limit(sql, 100).unwrap(),
                "SELECT * FROM (SELECT num FROM blocks) AS tidx_query LIMIT 100"
            );
        }

        // ClickHouse strings escape with a backslash, so the `;` after `\'` is
        // still inside the literal and must stay.
        assert_eq!(
            ClickHouseEngine::wrap_user_query_with_limit(r"SELECT 'a\';b' AS c FROM blocks;", 100)
                .unwrap(),
            r"SELECT * FROM (SELECT 'a\';b' AS c FROM blocks) AS tidx_query LIMIT 100"
        );
    }
}
