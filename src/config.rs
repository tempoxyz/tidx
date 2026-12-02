mod watcher;

pub use watcher::{ConfigWatcher, NewChainEvent, SharedHttpConfig};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    /// HTTP API settings
    #[serde(default)]
    pub http: HttpConfig,

    /// Prometheus metrics settings
    #[serde(default)]
    pub prometheus: PrometheusConfig,

    /// Chains to index
    pub chains: Vec<ChainConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HttpConfig {
    /// Enable HTTP API (default: true)
    #[serde(default = "default_true")]
    pub enabled: bool,

    /// HTTP API port (default: 8080)
    #[serde(default = "default_http_port")]
    pub port: u16,

    /// Bind address (default: 0.0.0.0)
    #[serde(default = "default_bind")]
    pub bind: String,

    /// Trusted CIDRs for admin operations (e.g., `100.64.0.0/10` for Tailscale)
    #[serde(default = "default_trusted_cidrs")]
    pub trusted_cidrs: Vec<String>,

    /// API statements that may run at once in this process, one-shot queries
    /// and live-stream statements together (default: 32). With several
    /// `tidx serve` copies, the database sees copies x this many.
    #[serde(default = "default_max_concurrent_queries")]
    pub max_concurrent_queries: usize,

    /// Live query streams this process accepts at once (default: 20).
    #[serde(default = "default_max_live_connections")]
    pub max_live_connections: usize,

    /// What `/query` may read: `full` (default) or `aggregate`, only the aggregate views
    /// that withhold cells under `MIN_GROUP_SIZE` accounts (see `crate::query::scope`).
    #[serde(default)]
    pub query_scope: crate::query::scope::QueryScope,

    /// Tenant-scoped queries with access tokens (see `crate::api::tenant_auth`). Off when absent.
    #[serde(default)]
    pub tenant_auth: Option<crate::api::tenant_auth::TenantAuthConfig>,
}

impl Default for HttpConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            port: 8080,
            bind: "0.0.0.0".to_string(),
            trusted_cidrs: default_trusted_cidrs(),
            max_concurrent_queries: default_max_concurrent_queries(),
            max_live_connections: default_max_live_connections(),
            query_scope: crate::query::scope::QueryScope::default(),
            tenant_auth: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrometheusConfig {
    /// Enable Prometheus metrics (default: true)
    #[serde(default = "default_true")]
    pub enabled: bool,

    /// Metrics port (default: 9090)
    #[serde(default = "default_metrics_port")]
    pub port: u16,
}

impl Default for PrometheusConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            port: 9090,
        }
    }
}

fn default_true() -> bool {
    true
}

fn default_http_port() -> u16 {
    8080
}

fn default_bind() -> String {
    "0.0.0.0".to_string()
}

fn default_max_concurrent_queries() -> usize {
    32
}

fn default_max_live_connections() -> usize {
    20
}

fn default_trusted_cidrs() -> Vec<String> {
    vec!["127.0.0.1/32".to_string(), "::1/128".to_string()]
}

fn default_metrics_port() -> u16 {
    9090
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChainConfig {
    /// Chain name (for display/logging)
    pub name: String,

    /// Chain ID
    pub chain_id: u64,

    /// RPC URL
    pub rpc_url: String,

    /// Environment variable name containing RPC Basic Auth credentials as `username:password`.
    /// When set, credentials are injected into `rpc_url` at startup.
    #[serde(default)]
    pub rpc_auth_env: Option<String>,

    /// PostgreSQL settings for this chain.
    #[serde(default)]
    pub postgres: Option<PostgresConfig>,

    /// Enable backfill to genesis (default: true)
    #[serde(default = "default_backfill")]
    pub backfill: bool,

    /// Batch size for RPC requests (default: 100)
    #[serde(default = "default_batch_size")]
    pub batch_size: u64,

    /// Number of concurrent gap-fill workers (default: 4)
    #[serde(default = "default_concurrency")]
    pub concurrency: usize,

    /// Complete backfill before starting realtime sync (default: false)
    /// When true, syncs all gaps to genesis before following chain head.
    /// When false (default), runs realtime and backfill concurrently.
    #[serde(default)]
    pub backfill_first: bool,

    /// Trust RPC data without validating parent hashes (default: false)
    /// When true, skips reorg detection for faster sync on trusted RPCs.
    /// Use for chains with frequent shallow reorgs where RPC is authoritative.
    #[serde(default)]
    pub trust_rpc: bool,

    /// ClickHouse OLAP settings (for analytical queries)
    #[serde(default)]
    pub clickhouse: Option<ClickHouseConfig>,

    /// Tiered-storage retention: keep a hot window in Postgres, prune the
    /// rest once durable in ClickHouse. Requires `[chains.clickhouse]` enabled.
    #[serde(default)]
    pub retention: Option<RetentionConfig>,

    /// Per-org projection for zone chains (TIP-1180): track ZoneIdentity
    /// orgs and copy each org's rows into its own schema, readable only by
    /// that org's role.
    #[serde(default)]
    pub orgs: Option<OrgsConfig>,
}

/// ZoneIdentity predeploy address on every zone.
pub const DEFAULT_ZONE_IDENTITY_ADDRESS: &str = "0x1c00000000000000000000000000000000000003";

/// Per-org projection settings (`[chains.orgs]`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrgsConfig {
    /// Track ZoneIdentity events and project each org's rows (default: false).
    #[serde(default)]
    pub enabled: bool,

    /// ZoneIdentity contract address (default: the zone predeploy 0x1c00...03).
    #[serde(default = "default_zone_identity_address")]
    pub identity_address: String,

    /// Also project into one ClickHouse database per org (default: false).
    /// Requires `[chains.clickhouse]` enabled.
    #[serde(default)]
    pub clickhouse: bool,

    /// Seal account addresses with keys in OpenBao Transit: the full-zone copy under the zone
    /// key, each org's copy under that org's key (see `crate::sync::org_seal`). Off when absent.
    #[serde(default)]
    pub seal: Option<crate::sync::org_seal::SealConfig>,
}

impl Default for OrgsConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            identity_address: default_zone_identity_address(),
            clickhouse: false,
            seal: None,
        }
    }
}

impl OrgsConfig {
    /// The identity contract address as 20 bytes.
    pub fn identity_address_bytes(&self) -> Result<[u8; 20]> {
        let raw = self.identity_address.trim();
        let hex_part = raw
            .strip_prefix("0x")
            .or_else(|| raw.strip_prefix("0X"))
            .unwrap_or(raw);
        let bytes = hex::decode(hex_part)
            .with_context(|| format!("Invalid orgs.identity_address: '{raw}'"))?;
        bytes
            .try_into()
            .map_err(|_| anyhow::anyhow!("orgs.identity_address must be 20 bytes: '{raw}'"))
    }
}

fn default_zone_identity_address() -> String {
    DEFAULT_ZONE_IDENTITY_ADDRESS.to_string()
}

/// Tiered-storage retention settings (Postgres hot window).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetentionConfig {
    /// How much recent data to keep in Postgres, e.g. "30d" or "36h".
    pub pg_keep: String,

    /// How often the pruner runs (default "1h").
    #[serde(default = "default_prune_interval")]
    pub prune_interval: String,

    /// Refuse to prune unless the ClickHouse archive has durably consumed
    /// the data (default true). `false` is an explicit opt-in to a rolling
    /// window where pruned history is gone forever.
    #[serde(default = "default_require_clickhouse")]
    pub require_clickhouse: bool,
}

impl RetentionConfig {
    pub fn pg_keep_duration(&self) -> Result<chrono::Duration> {
        parse_duration(&self.pg_keep)
            .with_context(|| format!("Invalid retention.pg_keep: '{}'", self.pg_keep))
    }

    pub fn prune_interval_duration(&self) -> Result<std::time::Duration> {
        let d = parse_duration(&self.prune_interval).with_context(|| {
            format!(
                "Invalid retention.prune_interval: '{}'",
                self.prune_interval
            )
        })?;
        Ok(d.to_std()?)
    }
}

fn default_prune_interval() -> String {
    "1h".to_string()
}

fn default_require_clickhouse() -> bool {
    true
}

/// Parse durations like "30d", "36h", "90m", "45s".
fn parse_duration(s: &str) -> Result<chrono::Duration> {
    let s = s.trim();
    if s.len() < 2 || !s.is_ascii() {
        anyhow::bail!("expected a duration like '30d', '12h', '30m', or '45s'");
    }
    let (num, unit) = s.split_at(s.len() - 1);
    let n: i64 = num
        .parse()
        .map_err(|_| anyhow::anyhow!("invalid number '{num}'"))?;
    if n <= 0 {
        anyhow::bail!("duration must be positive");
    }
    match unit {
        "d" => Ok(chrono::Duration::days(n)),
        "h" => Ok(chrono::Duration::hours(n)),
        "m" => Ok(chrono::Duration::minutes(n)),
        "s" => Ok(chrono::Duration::seconds(n)),
        _ => anyhow::bail!("unknown duration unit '{unit}' (use d, h, m, or s)"),
    }
}

/// PostgreSQL settings for a chain.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PostgresConfig {
    /// Connection URL used by the indexer and, unless `api_url` is set, the HTTP API.
    /// If `password_env` is set, the password in this URL is replaced with its value.
    pub url: String,

    /// Environment variable name containing the PostgreSQL password.
    /// When set, the password portion of `url` is replaced with this value.
    #[serde(default)]
    pub password_env: Option<String>,

    /// Separate PostgreSQL URL for the HTTP API (e.g., a CNPG `-r` read replica).
    /// When set, the API connection pool connects to this URL instead of `url`.
    #[serde(default)]
    pub api_url: Option<String>,

    /// Environment variable name containing the API PostgreSQL password.
    /// When set, replaces the password in `api_url`. Has no effect without `api_url`.
    #[serde(default)]
    pub api_password_env: Option<String>,

    /// Connections in the HTTP API's own pool: the `api_url` pool, and every
    /// pool of `tidx serve` (default: 16).
    #[serde(default)]
    pub api_pool_size: Option<usize>,

    /// How long an API request waits for a pooled connection before failing,
    /// in milliseconds, for `tidx serve` (default: no limit beyond the query
    /// timeout).
    #[serde(default)]
    pub api_pool_wait_ms: Option<u64>,
}

/// Configuration for ClickHouse OLAP engine
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClickHouseConfig {
    /// Enable ClickHouse OLAP queries (default: false)
    #[serde(default)]
    pub enabled: bool,

    /// Primary ClickHouse HTTP URL (default: http://clickhouse:8123)
    #[serde(default = "default_clickhouse_url")]
    pub url: String,

    /// Additional ClickHouse instance URLs for failover.
    /// Queries go to the primary `url`; failover instances are tried
    /// in order if the primary is unavailable.
    #[serde(default)]
    pub failover_urls: Vec<String>,

    /// Database name override (default: tidx_{chain_id})
    #[serde(default)]
    pub database: Option<String>,

    /// ClickHouse username for HTTP basic auth.
    #[serde(default)]
    pub user: Option<String>,

    /// Environment variable name containing the ClickHouse password.
    /// When set, the password is read from this env var at startup.
    #[serde(default)]
    pub password_env: Option<String>,

    /// ClickHouse user for `tidx serve`'s API queries, such as a read-only
    /// user. It must be allowed to set query settings (tidx sends
    /// `max_execution_time`, `max_result_bytes` and others on every
    /// request), so use `readonly = 2` or SELECT-only grants, not
    /// `readonly = 1`. Falls back to `user` and `password_env` when unset. `tidx up`
    /// and `tidx sync` keep using `user`, which view management needs.
    #[serde(default)]
    pub api_user: Option<String>,

    /// Environment variable holding `api_user`'s password.
    #[serde(default)]
    pub api_password_env: Option<String>,

    /// ClickHouse URL for `tidx serve`'s native ClickHouse queries, such as a
    /// replica that serves only reads, so that load stays off the replicas
    /// `tidx sync` writes to. Falls back to `url` and `failover_urls` when
    /// unset. Queries that PostgreSQL runs through pg_clickhouse (tiered
    /// storage) use `fdw_url` instead; point that at the replica too to move
    /// them.
    #[serde(default)]
    pub api_url: Option<String>,

    /// Failover URLs for `api_url`, tried in order when it is unreachable,
    /// such as the writer replicas. Needs `api_url`.
    #[serde(default)]
    pub api_failover_urls: Vec<String>,

    /// Scan and repair historical derived-table gaps on startup (default: true).
    #[serde(default = "default_true")]
    pub repair_derived_on_startup: bool,

    /// ClickHouse URL as reachable from the PostgreSQL server itself, used by
    /// the pg_clickhouse FDW for tiered queries (default: `url`).
    /// Set when PostgreSQL reaches ClickHouse via a different host than tidx.
    #[serde(default)]
    pub fdw_url: Option<String>,

    /// Create the database with `ENGINE = Replicated` and MergeTree-family
    /// tables as their `Replicated*` counterparts (default: false).
    ///
    /// Enable for self-hosted multi-replica ClickHouse coordinated by
    /// Keeper/ZooKeeper: a `Replicated` database only replicates DDL, so table
    /// engines must also be replicated for data to reach every replica. Leave
    /// off for ClickHouse Cloud (replication is implicit) and single-node
    /// instances. Only newly created objects are affected — existing databases
    /// and tables are never converted.
    #[serde(default)]
    pub replicated_database: bool,
}

impl ClickHouseConfig {
    /// Returns all URLs: primary first, then failover instances.
    pub fn all_urls(&self) -> Vec<&str> {
        let mut urls = vec![self.url.as_str()];
        urls.extend(self.failover_urls.iter().map(|u| u.as_str()));
        urls
    }

    /// URLs for API-only queries (`tidx serve`): `api_url` then
    /// `api_failover_urls` when `api_url` is set, else [`Self::all_urls`].
    pub fn api_urls(&self) -> Result<Vec<&str>> {
        let Some(api_url) = &self.api_url else {
            if !self.api_failover_urls.is_empty() {
                anyhow::bail!(
                    "clickhouse api_failover_urls is set without api_url; set api_url too"
                );
            }
            return Ok(self.all_urls());
        };
        let mut urls = vec![api_url.as_str()];
        urls.extend(self.api_failover_urls.iter().map(String::as_str));
        Ok(urls)
    }

    /// The user and password for API-only queries: `api_user` and
    /// `api_password_env` when `api_user` is set, else `user` and
    /// `password_env`.
    pub fn api_credentials(&self) -> Result<(Option<String>, Option<String>)> {
        let Some(user) = &self.api_user else {
            if self.api_password_env.is_some() {
                anyhow::bail!(
                    "clickhouse api_password_env is set without api_user; set api_user too, \
                     or serve would silently query as the writer user"
                );
            }
            return Ok((self.user.clone(), self.resolved_password()?));
        };
        let password = match &self.api_password_env {
            Some(env_var) => Some(std::env::var(env_var).with_context(|| {
                format!(
                    "clickhouse api_password_env '{env_var}' is set but environment variable not found"
                )
            })?),
            None => None,
        };
        Ok((Some(user.clone()), password))
    }

    /// Resolve the ClickHouse password from the environment variable specified by `password_env`.
    pub fn resolved_password(&self) -> Result<Option<String>> {
        match &self.password_env {
            Some(env_var) => {
                let password = std::env::var(env_var).with_context(|| {
                    format!(
                        "clickhouse password_env '{env_var}' is set but environment variable not found"
                    )
                })?;
                Ok(Some(password))
            }
            None => Ok(None),
        }
    }
}

impl Default for ClickHouseConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            url: "http://clickhouse:8123".to_string(),
            failover_urls: Vec::new(),
            database: None,
            user: None,
            password_env: None,
            api_user: None,
            api_password_env: None,
            api_url: None,
            api_failover_urls: Vec::new(),
            repair_derived_on_startup: true,
            fdw_url: None,
            replicated_database: false,
        }
    }
}

fn default_clickhouse_url() -> String {
    "http://clickhouse:8123".to_string()
}

fn default_backfill() -> bool {
    true
}

impl ChainConfig {
    /// Returns the RPC URL with Basic Auth credentials resolved from environment if configured.
    pub fn resolved_rpc_url(&self) -> Result<String> {
        let Some(env_var) = &self.rpc_auth_env else {
            return Ok(self.rpc_url.clone());
        };

        let auth = std::env::var(env_var).with_context(|| {
            format!("rpc_auth_env '{env_var}' is set but environment variable not found")
        })?;
        let (user, password) = auth.split_once(':').ok_or_else(|| {
            anyhow::anyhow!(
                "rpc_auth_env '{env_var}' must contain credentials as username:password"
            )
        })?;

        let mut url = url::Url::parse(&self.rpc_url)
            .with_context(|| format!("Invalid rpc_url: {}", self.rpc_url))?;
        url.set_username(user)
            .map_err(|()| anyhow::anyhow!("Failed to set username in rpc_url"))?;
        url.set_password(Some(password))
            .map_err(|()| anyhow::anyhow!("Failed to set password in rpc_url"))?;

        Ok(url.to_string())
    }

    /// Returns the configured RPC URL with any embedded credentials masked.
    pub fn redacted_rpc_url(&self) -> String {
        redact_url_credentials(&self.rpc_url)
    }

    /// PostgreSQL settings from `[chains.postgres]`.
    pub fn postgres(&self) -> Result<PostgresConfig> {
        self.postgres.clone().with_context(|| {
            format!(
                "chain '{}': missing [chains.postgres] section (set postgres.url; \
                 the root-level pg_url field was removed)",
                self.name
            )
        })
    }

    /// Returns the PostgreSQL connection URL with password resolved from environment if configured.
    /// If `postgres.password_env` is set, replaces the password in `postgres.url` with the env var value.
    pub fn resolved_pg_url(&self) -> Result<String> {
        let pg = self.postgres()?;
        match &pg.password_env {
            Some(env_var) => inject_password_from_env(&pg.url, env_var, "url", "password_env"),
            None => Ok(pg.url),
        }
    }

    /// Returns a separate API database URL for read-only queries.
    /// Returns `None` if `postgres.api_url` is not set (API uses the main pool).
    pub fn resolved_api_pg_url(&self) -> Result<Option<String>> {
        let pg = self.postgres()?;
        let Some(api_url) = pg.api_url else {
            return Ok(None);
        };
        match &pg.api_password_env {
            Some(env_var) => Ok(Some(inject_password_from_env(
                &api_url,
                env_var,
                "api_url",
                "api_password_env",
            )?)),
            None => Ok(Some(api_url)),
        }
    }

    /// Size of the HTTP API's own Postgres pool (default 16).
    pub fn api_pool_size(&self) -> Result<usize> {
        Ok(self.postgres()?.api_pool_size.unwrap_or(16).max(1))
    }

    /// How long an API request may wait for a pooled connection.
    pub fn api_pool_wait(&self) -> Result<Option<std::time::Duration>> {
        Ok(self
            .postgres()?
            .api_pool_wait_ms
            .map(std::time::Duration::from_millis))
    }

    /// PostgreSQL role the API pool connects as, when `postgres.api_url` is set
    /// and names a user. Does not resolve the API password.
    /// Org projection settings when `[chains.orgs]` is enabled.
    pub fn orgs_enabled(&self) -> Option<&OrgsConfig> {
        self.orgs.as_ref().filter(|orgs| orgs.enabled)
    }

    /// Name used in this chain's org roles: the chain name with '-' replaced
    /// by '_' (`moderato-zone-internal` -> `moderato_zone_internal`).
    pub fn slug(&self) -> String {
        self.name.replace('-', "_")
    }

    pub fn api_pg_role(&self) -> Result<Option<String>> {
        let Some(api_url) = self.postgres()?.api_url else {
            return Ok(None);
        };
        let config: tokio_postgres::Config = api_url
            .parse()
            .with_context(|| format!("Invalid postgres api_url: {api_url}"))?;
        Ok(config.get_user().map(str::to_string))
    }
}

/// Replaces the password in `raw_url` with the value of `env_var`.
fn inject_password_from_env(
    raw_url: &str,
    env_var: &str,
    url_field: &str,
    env_field: &str,
) -> Result<String> {
    let password = std::env::var(env_var).with_context(|| {
        format!("postgres {env_field} '{env_var}' is set but environment variable not found")
    })?;
    let mut url = url::Url::parse(raw_url)
        .with_context(|| format!("Invalid postgres {url_field}: {raw_url}"))?;
    url.set_password(Some(&password))
        .map_err(|()| anyhow::anyhow!("Failed to set password in postgres {url_field}"))?;
    Ok(url.to_string())
}

pub fn redact_url_credentials(raw_url: &str) -> String {
    let Ok(mut url) = url::Url::parse(raw_url) else {
        return "[invalid rpc_url]".to_string();
    };

    if url.username().is_empty() && url.password().is_none() {
        return raw_url.to_string();
    }

    let _ = url.set_username("****");
    let _ = url.set_password(Some("****"));
    url.to_string()
}

fn default_batch_size() -> u64 {
    100
}

fn default_concurrency() -> usize {
    4
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let content = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read config file: {}", path.display()))?;

        let config: Config = toml::from_str(&content)
            .with_context(|| format!("Failed to parse config file: {}", path.display()))?;

        if config.chains.is_empty() {
            anyhow::bail!("No chains configured. Add at least one [[chains]] section.");
        }

        for chain in &config.chains {
            chain
                .postgres()
                .with_context(|| format!("chain '{}': invalid PostgreSQL config", chain.name))?;
            if let Some(retention) = &chain.retention {
                let keep = retention.pg_keep_duration().with_context(|| {
                    format!("chain '{}': invalid [chains.retention]", chain.name)
                })?;
                retention.prune_interval_duration().with_context(|| {
                    format!("chain '{}': invalid [chains.retention]", chain.name)
                })?;
                anyhow::ensure!(
                    keep >= chrono::Duration::days(1),
                    "chain '{}': retention.pg_keep must be at least 1d",
                    chain.name
                );
                let ch_enabled = chain.clickhouse.as_ref().is_some_and(|c| c.enabled);
                anyhow::ensure!(
                    ch_enabled || !retention.require_clickhouse,
                    "chain '{}': [chains.retention] requires [chains.clickhouse] with enabled = true \
                     (pruned data must remain queryable in the ClickHouse archive). \
                     Set retention.require_clickhouse = false to run a rolling window without an archive",
                    chain.name
                );
            }
            if let Some(orgs) = chain.orgs_enabled() {
                orgs.identity_address_bytes()
                    .with_context(|| format!("chain '{}': invalid [chains.orgs]", chain.name))?;
                anyhow::ensure!(
                    !chain.name.is_empty()
                        && chain
                            .name
                            .chars()
                            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-'),
                    "chain '{}': [chains.orgs] needs a chain name of lowercase letters, digits and '-'",
                    chain.name
                );
                let ch_enabled = chain.clickhouse.as_ref().is_some_and(|c| c.enabled);
                anyhow::ensure!(
                    ch_enabled || !orgs.clickhouse,
                    "chain '{}': orgs.clickhouse = true requires [chains.clickhouse] with enabled = true",
                    chain.name
                );
            }
        }

        Ok(config)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_chain_config_defaults() {
        let toml_str = r#"
            name = "test"
            chain_id = 1
            rpc_url = "http://localhost:8545"

            [postgres]
            url = "postgres://localhost/test"
        "#;

        let config: ChainConfig = toml::from_str(toml_str).unwrap();

        assert!(config.backfill);
        assert_eq!(config.batch_size, 100);
        assert_eq!(config.concurrency, 4);
    }

    #[test]
    fn test_full_config_with_multiple_chains() {
        let toml_str = r#"
            [http]
            enabled = true
            port = 8080
            
            [prometheus]
            enabled = true
            port = 9090
            
            [[chains]]
            name = "chain1"
            chain_id = 1
            rpc_url = "http://localhost:8545"

            [chains.postgres]
            url = "postgres://localhost/chain1"
            
            [[chains]]
            name = "chain2"
            chain_id = 2
            rpc_url = "http://localhost:8546"

            [chains.postgres]
            url = "postgres://localhost/chain2"
        "#;

        let config: Config = toml::from_str(toml_str).unwrap();

        assert_eq!(config.chains.len(), 2);
    }

    #[test]
    fn test_clickhouse_config_with_failover() {
        let toml_str = r#"
            name = "test"
            chain_id = 1
            rpc_url = "http://localhost:8545"

            [postgres]
            url = "postgres://localhost/test"

            [clickhouse]
            enabled = true
            url = "http://clickhouse-1:8123"
            failover_urls = ["http://clickhouse-2:8123", "http://clickhouse-3:8123"]
        "#;

        let config: ChainConfig = toml::from_str(toml_str).unwrap();
        let ch = config.clickhouse.unwrap();

        assert!(ch.enabled);
        assert_eq!(ch.url, "http://clickhouse-1:8123");
        assert_eq!(ch.failover_urls.len(), 2);
        assert!(ch.repair_derived_on_startup);
        assert!(!ch.replicated_database);
        assert_eq!(
            ch.all_urls(),
            vec![
                "http://clickhouse-1:8123",
                "http://clickhouse-2:8123",
                "http://clickhouse-3:8123",
            ]
        );
    }

    #[test]
    fn test_clickhouse_config_replicated_database() {
        let toml_str = r#"
            name = "test"
            chain_id = 1
            rpc_url = "http://localhost:8545"

            [postgres]
            url = "postgres://localhost/test"

            [clickhouse]
            enabled = true
            url = "http://clickhouse:8123"
            replicated_database = true
        "#;

        let config: ChainConfig = toml::from_str(toml_str).unwrap();
        assert!(config.clickhouse.unwrap().replicated_database);
    }

    #[test]
    fn test_clickhouse_config_without_failover() {
        let toml_str = r#"
            name = "test"
            chain_id = 1
            rpc_url = "http://localhost:8545"

            [postgres]
            url = "postgres://localhost/test"

            [clickhouse]
            enabled = true
            url = "http://clickhouse:8123"
        "#;

        let config: ChainConfig = toml::from_str(toml_str).unwrap();
        let ch = config.clickhouse.unwrap();

        assert_eq!(ch.failover_urls, Vec::<String>::new());
        assert_eq!(ch.all_urls(), vec!["http://clickhouse:8123"]);
        assert!(ch.repair_derived_on_startup);
    }

    #[test]
    fn test_clickhouse_config_can_disable_startup_derived_repair() {
        let toml_str = r#"
            name = "test"
            chain_id = 1
            rpc_url = "http://localhost:8545"

            [postgres]
            url = "postgres://localhost/test"

            [clickhouse]
            enabled = true
            repair_derived_on_startup = false
        "#;

        let config: ChainConfig = toml::from_str(toml_str).unwrap();
        let ch = config.clickhouse.unwrap();

        assert!(!ch.repair_derived_on_startup);
    }

    fn test_chain(postgres: Option<PostgresConfig>) -> ChainConfig {
        ChainConfig {
            name: "test".to_string(),
            chain_id: 1,
            rpc_url: "http://localhost:8545".to_string(),
            rpc_auth_env: None,
            postgres,
            backfill: true,
            batch_size: 100,
            concurrency: 4,
            backfill_first: false,
            trust_rpc: false,
            clickhouse: None,
            retention: None,
            orgs: None,
        }
    }

    fn pg(url: &str) -> PostgresConfig {
        PostgresConfig {
            url: url.to_string(),
            password_env: None,
            api_url: None,
            api_password_env: None,
            api_pool_size: None,
            api_pool_wait_ms: None,
        }
    }

    #[test]
    fn test_orgs_section_defaults() {
        let toml_str = r#"
            name = "moderato-zone-internal"
            chain_id = 1
            rpc_url = "http://localhost:8545"

            [orgs]
            enabled = true
        "#;
        let config: ChainConfig = toml::from_str(toml_str).unwrap();
        let orgs = config.orgs_enabled().unwrap();
        assert_eq!(orgs.identity_address, DEFAULT_ZONE_IDENTITY_ADDRESS);
        assert!(!orgs.clickhouse);
        assert_eq!(orgs.identity_address_bytes().unwrap()[0], 0x1c);
        assert_eq!(config.slug(), "moderato_zone_internal");

        let disabled: ChainConfig = toml::from_str(
            r#"
            name = "test"
            chain_id = 1
            rpc_url = "http://localhost:8545"
        "#,
        )
        .unwrap();
        assert!(disabled.orgs_enabled().is_none());
    }

    #[test]
    fn test_postgres_section_parses() {
        let toml_str = r#"
            name = "test"
            chain_id = 1
            rpc_url = "http://localhost:8545"

            [postgres]
            url = "postgres://localhost/test"
            api_url = "postgres://localhost/test_r"
        "#;

        let config: ChainConfig = toml::from_str(toml_str).unwrap();
        assert_eq!(
            config.resolved_pg_url().unwrap(),
            "postgres://localhost/test"
        );
        assert_eq!(
            config.resolved_api_pg_url().unwrap().unwrap(),
            "postgres://localhost/test_r"
        );
    }

    #[test]
    fn test_api_pg_role_from_api_url() {
        let mut postgres = pg("postgres://tidx@localhost/test");
        assert_eq!(
            test_chain(Some(postgres.clone())).api_pg_role().unwrap(),
            None
        );

        postgres.api_url = Some("postgres://tidx_api:pw@localhost/test".to_string());
        assert_eq!(
            test_chain(Some(postgres.clone())).api_pg_role().unwrap(),
            Some("tidx_api".to_string())
        );

        postgres.api_url = Some("postgres://localhost/test".to_string());
        assert_eq!(test_chain(Some(postgres)).api_pg_role().unwrap(), None);
    }

    #[test]
    fn test_missing_postgres_config_errors() {
        let config = test_chain(None);
        assert!(config.resolved_pg_url().is_err());
    }

    #[test]
    fn test_removed_root_pg_url_errors() {
        let toml_str = r#"
            name = "test"
            chain_id = 1
            rpc_url = "http://localhost:8545"
            pg_url = "postgres://user:pass@localhost/db"
        "#;

        let config: ChainConfig = toml::from_str(toml_str).unwrap();
        let err = config.resolved_pg_url().unwrap_err().to_string();
        assert!(err.contains("missing [chains.postgres]"), "{err}");
    }

    #[test]
    fn test_resolved_pg_url_without_env() {
        let config = test_chain(Some(pg("postgres://user:pass@localhost/db")));

        assert_eq!(
            config.resolved_pg_url().unwrap(),
            "postgres://user:pass@localhost/db"
        );
    }

    #[test]
    fn test_resolved_pg_url_with_env() {
        // PATH is always set, use it to test env var substitution
        let config = test_chain(Some(PostgresConfig {
            password_env: Some("PATH".to_string()),
            ..pg("postgres://user:placeholder@localhost/db")
        }));

        let resolved = config.resolved_pg_url().unwrap();
        assert!(resolved.starts_with("postgres://user:"));
        assert!(resolved.ends_with("@localhost/db"));
        assert!(!resolved.contains("placeholder"));
    }

    #[test]
    fn test_resolved_pg_url_missing_env() {
        let config = test_chain(Some(PostgresConfig {
            password_env: Some("NONEXISTENT_VAR_XYZ_999".to_string()),
            ..pg("postgres://user:placeholder@localhost/db")
        }));

        assert!(config.resolved_pg_url().is_err());
    }

    #[test]
    fn test_resolved_rpc_url_with_auth_env() {
        let mut config = test_chain(Some(pg("postgres://user:pass@localhost/db")));
        config.rpc_url = "https://rpc.example.com".to_string();
        config.rpc_auth_env = Some("PATH".to_string());

        let resolved = config.resolved_rpc_url().unwrap();
        assert!(resolved.starts_with("https://"));
        assert!(resolved.contains('@'));
        assert!(resolved.ends_with("rpc.example.com/"));
    }

    #[test]
    fn test_redact_url_credentials_masks_userinfo() {
        assert_eq!(
            redact_url_credentials("https://user:secret@rpc.example.com/path"),
            "https://****:****@rpc.example.com/path"
        );
        assert_eq!(
            redact_url_credentials("https://rpc.example.com/path"),
            "https://rpc.example.com/path"
        );
    }

    #[test]
    fn clickhouse_api_urls_fall_back_to_writer_urls() {
        let mut ch = ClickHouseConfig {
            url: "http://w0:8123".to_string(),
            failover_urls: vec!["http://w1:8123".to_string()],
            ..Default::default()
        };
        assert_eq!(ch.api_urls().unwrap(), ["http://w0:8123", "http://w1:8123"]);

        ch.api_url = Some("http://reader:8123".to_string());
        ch.api_failover_urls = vec!["http://w0:8123".to_string()];
        assert_eq!(
            ch.api_urls().unwrap(),
            ["http://reader:8123", "http://w0:8123"]
        );
        assert_eq!(ch.all_urls(), ["http://w0:8123", "http://w1:8123"]);

        ch.api_url = None;
        assert!(ch.api_urls().is_err());
    }

    #[test]
    fn api_limits_default_to_previous_constants() {
        // Configs written before these settings existed must behave as before.
        let http: HttpConfig = toml::from_str("port = 8080").unwrap();
        assert_eq!(http.max_concurrent_queries, 32);
        assert_eq!(http.max_live_connections, 20);
        let pg: PostgresConfig = toml::from_str("url = \"postgres://u@h/db\"").unwrap();
        assert_eq!(pg.api_pool_size, None);
        assert_eq!(pg.api_pool_wait_ms, None);
    }

    #[test]
    fn clickhouse_api_credentials_fall_back_to_writer_user() {
        let ch: ClickHouseConfig = toml::from_str("user = \"writer\"").unwrap();
        assert_eq!(ch.api_credentials().unwrap(), (Some("writer".into()), None));

        let ch: ClickHouseConfig =
            toml::from_str("user = \"writer\"\napi_user = \"reader\"").unwrap();
        assert_eq!(ch.api_credentials().unwrap(), (Some("reader".into()), None));

        // A password without its user is a config error, not a silent
        // fallback to the writer.
        let ch: ClickHouseConfig =
            toml::from_str("user = \"writer\"\napi_password_env = \"X\"").unwrap();
        assert!(ch.api_credentials().is_err());
    }
}
