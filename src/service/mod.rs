mod numeric;

use anyhow::{Result, anyhow};
use chrono::{DateTime, Utc};
use futures::TryStreamExt;
use serde::Serialize;
use sqlparser::dialect::GenericDialect;
use sqlparser::tokenizer::{Token, Tokenizer};
use std::sync::Arc;
use std::task::Poll;
use std::time::{Duration, Instant};
use tokio_postgres::error::SqlState;
use tokio_postgres::types::{FromSql, ToSql, Type};

use crate::db::Pool;
use crate::metrics;
use crate::query::{
    EventSignature, HARD_LIMIT_MAX, TieredSplit, apply_event_signature_ctes_postgres,
    apply_event_signature_ctes_tiered, plan_tiered_split, prepare_blocking, validate_query,
};

#[derive(Debug, Clone, Serialize)]
pub struct SyncStatus {
    pub chain_id: i64,
    pub head_num: i64,
    pub synced_num: i64,
    pub tip_num: i64,
    pub lag: i64,
    pub gap_blocks: i64,
    /// Latest exact gaps reported by the sync loop.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub gaps: Vec<(i64, i64)>,
    pub backfill_num: Option<i64>,
    pub backfill_remaining: i64,
    /// Lowest block in the contiguous ClickHouse archive interval.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archive_backfill_num: Option<i64>,
    /// Highest block in the contiguous ClickHouse archive interval.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archive_tip_num: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub archive_backfill_remaining: Option<i64>,
    pub sync_rate: Option<f64>,
    pub eta_secs: Option<f64>,
    pub updated_at: DateTime<Utc>,
    /// Per-table high-water marks for PostgreSQL.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub postgres: Option<StoreStatus>,
    /// Per-table high-water marks for ClickHouse (if enabled).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub clickhouse: Option<StoreStatus>,
}

/// Per-table high-water marks for a storage backend.
#[derive(Debug, Clone, Serialize)]
pub struct StoreStatus {
    pub blocks: Option<i64>,
    pub txs: Option<i64>,
    pub logs: Option<i64>,
    pub receipts: Option<i64>,
    /// Write rate in blocks/sec (from rolling window)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rate: Option<f64>,
    /// Cumulative row counts (since process start)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub blocks_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub txs_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub logs_count: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub receipts_count: Option<u64>,
}

pub async fn get_all_status(pool: &Pool) -> Result<Vec<SyncStatus>> {
    let conn = pool.get().await?;

    let rows = conn
        .query(
            "SELECT chain_id, head_num, synced_num, tip_num, backfill_num, started_at, updated_at, pruned_below, archive_tip_num, archive_backfill_num FROM sync_state ORDER BY chain_id",
            &[],
        )
        .await?;

    Ok(rows
        .iter()
        .map(|row| {
            let synced_num: i64 = row.get(2);
            let tip_num: i64 = row.get(3);
            let backfill_num: Option<i64> = row.get(4);
            let started_at: Option<DateTime<Utc>> = row.get(5);
            let pruned_below: i64 = row.get(7);
            let archive_tip_num: i64 = row.get(8);
            let archive_backfill_num: Option<i64> = row.get(9);

            // Blocks at or below the prune floor were intentionally dropped.
            let backfill_remaining = match backfill_num {
                None => synced_num.saturating_sub(1 + pruned_below).max(0),
                Some(n) => n.saturating_sub(1 + pruned_below).max(0),
            };

            let sync_rate = started_at.and_then(|started| {
                let elapsed = Utc::now().signed_duration_since(started);
                let secs = elapsed.num_seconds() as f64;
                let total_indexed = match backfill_num {
                    Some(n) => synced_num - n + 1,
                    None => 1,
                };
                if secs > 0.0 {
                    Some(total_indexed as f64 / secs)
                } else {
                    None
                }
            });

            let eta_secs = sync_rate.and_then(|rate| {
                if rate > 0.0 {
                    Some(backfill_remaining as f64 / rate)
                } else {
                    None
                }
            });

            // Gap = blocks between synced_num and tip_num that may be missing
            let gap_blocks = tip_num.saturating_sub(synced_num);
            let gaps = metrics::get_gap_status(row.get::<_, i64>(0) as u64, "postgres")
                .map(|status| {
                    status
                        .ranges
                        .into_iter()
                        .map(|(start, end)| (start as i64, end as i64))
                        .collect()
                })
                .unwrap_or_default();

            SyncStatus {
                chain_id: row.get(0),
                head_num: row.get(1),
                synced_num,
                tip_num,
                lag: row.get::<_, i64>(1) - tip_num, // lag from head to tip (realtime)
                gap_blocks,
                gaps,
                backfill_num,
                backfill_remaining,
                archive_backfill_num,
                archive_tip_num: archive_backfill_num.map(|_| archive_tip_num),
                archive_backfill_remaining: archive_backfill_num.map(|n| n.saturating_sub(1)),
                sync_rate,
                eta_secs,
                updated_at: row.get(6),
                postgres: None,
                clickhouse: None,
            }
        })
        .collect())
}

#[derive(Debug, Clone, Serialize)]
pub struct QueryResult {
    pub columns: Vec<String>,
    pub rows: Vec<Vec<serde_json::Value>>,
    pub row_count: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub engine: Option<String>,
    /// Server-side query execution time in milliseconds
    #[serde(skip_serializing_if = "Option::is_none")]
    pub query_time_ms: Option<f64>,
}

impl From<crate::clickhouse::QueryResult> for QueryResult {
    fn from(r: crate::clickhouse::QueryResult) -> Self {
        Self {
            columns: r.columns,
            rows: r.rows,
            row_count: r.row_count,
            engine: r.engine,
            query_time_ms: r.query_time_ms,
        }
    }
}

#[derive(Clone)]
pub struct QueryOptions {
    pub timeout_ms: u64,
    pub limit: i64,
}

impl Default for QueryOptions {
    fn default() -> Self {
        Self {
            timeout_ms: 5000,
            limit: HARD_LIMIT_MAX,
        }
    }
}

const MAX_QUERY_RESULT_BYTES: usize = 10 * 1024 * 1024;

/// Most bytes PostgreSQL may send for one result, counted by wire length. It
/// bounds the bytes read for cells the response may drop, such as arrays,
/// which format as null. It is larger than [`MAX_QUERY_RESULT_BYTES`]
/// because such cells are not returned.
const MAX_QUERY_WIRE_BYTES: usize = 4 * MAX_QUERY_RESULT_BYTES;
const MAX_CELL_BYTES: usize = 1024 * 1024;

/// Text PostgreSQL puts in the error that [`bound_row_size`] raises for a row
/// over [`MAX_QUERY_RESULT_BYTES`]. [`is_row_too_large`] looks for it.
const ROW_TOO_LARGE_MARKER: &str = "tidx_row_too_large";

/// Alias of the subquery [`bound_row_size`] wraps around a public query.
const BOUNDED_ROW_ALIAS: &str = "tidx_bounded_row";

/// Most cells (rows times columns) one result may hold: [`HARD_LIMIT_MAX`] rows
/// of 100 columns, above the widest core table. Even an empty cell keeps a
/// `serde_json::Value` (up to 72 bytes) alive for the whole request, so the
/// byte budget alone would let a result hold millions of them.
const MAX_QUERY_CELLS: usize = 1_000_000;

#[derive(Debug, thiserror::Error)]
enum PostgresQueryFailure {
    #[error("Query timeout")]
    Timeout,
    #[error("{message}")]
    Database { code: SqlState, message: String },
    #[error("{message}")]
    Unavailable { message: String },
    #[error("{message}")]
    Processing { message: String },
}

/// Execute a query on PostgreSQL.
pub async fn execute_query_postgres(
    pool: &Pool,
    sql: &str,
    signatures: &[&str],
    options: &QueryOptions,
) -> Result<QueryResult> {
    PostgresQuery::prepare(sql, signatures, options)
        .await?
        .execute(pool, &[], options)
        .await
}

/// A public query rewritten and validated for PostgreSQL once, so that it can
/// run repeatedly with different parameters, e.g. once per block for a live
/// stream.
#[derive(Clone, Debug)]
pub struct PostgresQuery {
    sql: String,
}

impl PostgresQuery {
    pub fn new(sql: &str, signatures: &[&str], options: &QueryOptions) -> Result<Self> {
        let sql = apply_event_signature_ctes_postgres(sql, signatures)?;

        // Validate query (after CTE wrapping so signature-derived table names are valid)
        validate_query(&sql)?;

        // Add LIMIT if not present (AST-based detection to avoid string matching bypass)
        let sql = append_limit_if_missing(&sql, options.limit);

        // Convert '0x...' hex literals to '\x...' bytea literals for PostgreSQL
        // Only replace hex values (40+ chars), not short '0x' prefixes used in concat()
        let sql = crate::query::convert_hex_literals_postgres(&sql);

        // Check that the rewrites (LIMIT, hex literals) left nothing that
        // PostgreSQL lexes differently from the validator. The full check ran
        // above: the appended LIMIT comes from the caller's options and may
        // exceed the cap on user-written limits.
        crate::query::reject_postgres_lexer_mismatches(&sql)?;

        Ok(Self { sql })
    }

    /// [`Self::new`] on the blocking pool, for async callers.
    pub async fn prepare(sql: &str, signatures: &[&str], options: &QueryOptions) -> Result<Self> {
        let options = options.clone();
        prepare_blocking(sql, signatures, move |sql, signatures| {
            Self::new(sql, signatures, &options)
        })
        .await
    }

    /// The rewritten SQL that runs on PostgreSQL.
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// Run the query, binding `params` to its `$n` placeholders.
    pub async fn execute(
        &self,
        pool: &Pool,
        params: &[(&(dyn ToSql + Sync), Type)],
        options: &QueryOptions,
    ) -> Result<QueryResult> {
        run_pg_query(pool, &self.sql, params, options, &[], &[], "postgres").await
    }
}

/// ClickHouse settings for public queries (native `engine=clickhouse` and the
/// tiered cold arm): ISO timestamps for [`normalize_datetime_columns`].
/// The shared response decoder preserves wide integers under either quoting setting.
const CH_QUERY_SETTINGS: &[(&str, &str)] = &[
    ("date_time_output_format", "iso"),
    // No `final = 1`: reads match the native ClickHouse engine's semantics
    // (unmerged ReplacingMergeTree duplicates are possible but rare, and the
    // split cold arm only reads long-merged history below the prune boundary).
];

/// Execute a public query directly on ClickHouse.
pub async fn execute_query_clickhouse(
    clickhouse: &crate::clickhouse::ClickHouseEngine,
    sql: &str,
    signatures: &[&str],
    options: &QueryOptions,
) -> Result<QueryResult> {
    let mut result = clickhouse
        .query_user_with_settings(
            sql,
            signatures,
            options.timeout_ms,
            options.limit,
            CH_QUERY_SETTINGS,
        )
        .await?;
    normalize_datetime_columns(&mut result);
    Ok(result.into())
}

/// Strip `LowCardinality(...)` and `Nullable(...)` from a ClickHouse column
/// type, e.g. `LowCardinality(Nullable(DateTime('UTC')))` → `DateTime('UTC')`.
fn ch_base_type(mut ty: &str) -> &str {
    while let Some(inner) = ty
        .strip_prefix("Nullable(")
        .or_else(|| ty.strip_prefix("LowCardinality("))
        .and_then(|t| t.strip_suffix(')'))
    {
        ty = inner;
    }
    ty
}

/// Rewrite `DateTime*` columns (fetched with `date_time_output_format=iso`)
/// from ClickHouse ISO strings to chrono RFC 3339, the formatting
/// [`try_format_column_json`] gives PostgreSQL `timestamptz`.
fn normalize_datetime_columns(result: &mut crate::clickhouse::QueryResult) {
    for (i, ty) in result.column_types.iter().enumerate() {
        if !ch_base_type(ty).starts_with("DateTime") {
            continue;
        }
        for row in &mut result.rows {
            if let Some(serde_json::Value::String(s)) = row.get_mut(i)
                && let Ok(v) = DateTime::parse_from_rfc3339(s)
            {
                *s = v.with_timezone(&Utc).to_rfc3339();
            }
        }
    }
}

/// Rewrite ClickHouse JSON values to the hot (PostgreSQL) arm's
/// representations, per column type:
///
/// - `Int64`/`UInt64`: quoted string → JSON number (PG int8 is a number);
/// - `DateTime*`: see [`normalize_datetime_columns`];
/// - Wider integers already have the exact decimal string used for PG NUMERIC.
/// - `selector_null_cols` (projection indexes): '' → NULL, undoing the
///   ClickHouse sink's empty-string encoding of PG NULL selectors.
fn normalize_cold_result(
    result: &mut crate::clickhouse::QueryResult,
    selector_null_cols: &[usize],
) {
    for &i in selector_null_cols {
        for row in &mut result.rows {
            if let Some(cell) = row.get_mut(i)
                && matches!(&*cell, serde_json::Value::String(s) if s.is_empty())
            {
                *cell = serde_json::Value::Null;
            }
        }
    }
    normalize_datetime_columns(result);
    for (i, ty) in result.column_types.iter().enumerate() {
        enum Kind {
            Int64,
            UInt64,
        }
        let kind = match ch_base_type(ty) {
            "Int64" => Kind::Int64,
            "UInt64" => Kind::UInt64,
            _ => continue,
        };
        for row in &mut result.rows {
            let Some(cell) = row.get_mut(i) else { continue };
            let serde_json::Value::String(s) = &*cell else {
                continue;
            };
            match kind {
                Kind::Int64 => {
                    if let Ok(v) = s.parse::<i64>() {
                        *cell = serde_json::Value::Number(v.into());
                    }
                }
                Kind::UInt64 => {
                    if let Ok(v) = s.parse::<u64>() {
                        *cell = serde_json::Value::Number(v.into());
                    }
                }
            }
        }
    }
}

/// Floor for the cold arm's remaining timeout budget.
const TIERED_COLD_MIN_TIMEOUT_MS: u64 = 250;

/// Extra headroom on `statement_timeout` for FDW sessions: pg_clickhouse
/// 0.3.x double-frees (and restarts PostgreSQL) when a statement-timeout
/// cancel lands mid ClickHouse scan, so ClickHouse's own deadline
/// (`max_execution_time`) must always fire first.
const FDW_STATEMENT_TIMEOUT_MARGIN_MS: u64 = 5_000;

/// Hot-confined aggregates whose proven scan span is at least this many
/// blocks route to ClickHouse: columnar scans beat PostgreSQL index scans
/// on wide-window rollups, while narrow shapes (page-enrichment IN-lists
/// near the tip) stay on PostgreSQL.
const TIERED_HOT_AGG_CH_MIN_SPAN: i64 = 50_000;

/// Whether a hot-window-confined query should still prefer the ClickHouse
/// archive: an aggregation shape scanning a wide (or unprovable) block span.
fn hot_query_prefers_clickhouse(hw: &crate::query::HotWindow, tip: i64) -> bool {
    hw.aggregate
        && hw
            .floor
            .is_none_or(|floor| tip.saturating_sub(floor) >= TIERED_HOT_AGG_CH_MIN_SPAN)
}

/// Execute a query on the tiered engine.
///
/// Eligible shapes (see [`plan_tiered_split`]) are split at the prune
/// boundary and served natively — hot arm on PostgreSQL `public.*`, cold arm
/// on ClickHouse — then stitched. A failing hot arm degrades the split to
/// the native ClickHouse archive. Split-ineligible queries provably confined
/// to the hot window run on plain PostgreSQL, except wide-span aggregates,
/// which ClickHouse serves faster. Everything else runs natively on the
/// ClickHouse archive (it holds full history), falling back on failure:
/// hot-confined queries to plain PostgreSQL, the rest to the pg_clickhouse
/// FDW (`ch.*`).
pub async fn execute_query_tiered(
    pool: &Pool,
    clickhouse: Option<&crate::clickhouse::ClickHouseEngine>,
    chain_id: u64,
    sql: &str,
    signatures: &[&str],
    options: &QueryOptions,
) -> Result<QueryResult> {
    with_request_deadline(
        options,
        execute_query_tiered_inner(pool, clickhouse, chain_id, sql, signatures, options),
    )
    .await
}

async fn execute_query_tiered_inner(
    pool: &Pool,
    clickhouse: Option<&crate::clickhouse::ClickHouseEngine>,
    chain_id: u64,
    sql: &str,
    signatures: &[&str],
    options: &QueryOptions,
) -> Result<QueryResult> {
    // The keyword check, the split planner and the hot-window check parse the
    // raw input, partly on this worker: bound it before any of them runs.
    crate::query::check_event_signature_limits(sql, signatures)?;
    // Parts of this query may run natively on ClickHouse, which only applies
    // the ClickHouse validator: keep PostgreSQL's session-keyword rule.
    crate::query::reject_postgres_session_keywords(sql)?;
    // Keep its lexer checks too, so a query the PostgreSQL path rejects can't
    // run there instead.
    crate::query::reject_postgres_lexer_mismatches(sql)?;
    // ClickHouse rejects backslashes in quoted identifiers, so such a query
    // can't run natively there: read the archive through pg_clickhouse.
    let native_ok = !sql.contains('\\')
        || prepare_blocking(sql, signatures, |sql, _| {
            Ok(crate::query::reject_clickhouse_backslash_identifiers(sql).is_ok())
        })
        .await?;
    let crate::db::tiered::PruneBoundary {
        boundary,
        boundary_ts,
        tip,
    } = within_query_timeout(
        options,
        crate::db::tiered::fetch_prune_boundary(pool, chain_id),
    )
    .await?;
    if boundary <= 0 {
        // Nothing pruned yet: full history is hot in PostgreSQL.
        let mut result = execute_query_postgres(pool, sql, signatures, options).await?;
        result.engine = Some("tiered".to_string());
        return Ok(result);
    }
    match try_execute_tiered_split(
        pool, clickhouse, native_ok, boundary, sql, signatures, options,
    )
    .await?
    {
        Some(result) => Ok(result),
        None => {
            let hot = crate::query::hot_window_confinement(sql, boundary, boundary_ts, signatures);
            let hot_on_pg = match &hot {
                Some(hw) => clickhouse.is_none() || !hot_query_prefers_clickhouse(hw, tip),
                None => false,
            };
            if hot_on_pg {
                // Every scan is provably above the prune boundary and
                // index-friendly: plain PostgreSQL serves it whole.
                let start = Instant::now();
                let mut result = match execute_query_postgres(pool, sql, signatures, options).await
                {
                    Ok(result) => result,
                    // A split query would have degraded to the archive; only
                    // the split's shapes read the same through pg_clickhouse.
                    Err(e)
                        if clickhouse.is_some()
                            && !native_ok
                            && is_retryable_hot_postgres_failure(&e) =>
                    {
                        let Some(selector_null_cols) =
                            split_selector_null_cols(sql, signatures).await?
                        else {
                            return Err(e);
                        };
                        degrade_split_to_fdw(
                            pool,
                            sql,
                            signatures,
                            &selector_null_cols,
                            e,
                            options,
                            start,
                        )
                        .await?
                    }
                    Err(e) => return Err(e),
                };
                result.engine = Some("tiered".to_string());
                return Ok(result);
            }
            // Cold/unbounded history, or a hot wide-span aggregate: run
            // against the full ClickHouse archive — natively first (columnar
            // sorts/aggregates, no FDW row transfer), with fallback when
            // ClickHouse fails (e.g. bare UNION, timestamp literals).
            let start = Instant::now();
            let native = match clickhouse.filter(|_| native_ok) {
                Some(ch) => Some(
                    ch.query_user_with_settings(
                        sql,
                        signatures,
                        options.timeout_ms,
                        options.limit,
                        CH_QUERY_SETTINGS,
                    )
                    .await,
                ),
                None => None,
            };
            match native {
                Some(Ok(mut raw)) => {
                    normalize_cold_result(&mut raw, &[]);
                    let mut result: QueryResult = raw.into();
                    result.engine = Some("tiered".to_string());
                    result.query_time_ms = Some(start.elapsed().as_secs_f64() * 1000.0);
                    Ok(result)
                }
                // Unreachable ClickHouse: pg_clickhouse shares the fate, but
                // plain PostgreSQL is complete for hot-confined queries.
                Some(Err(e)) if hot.is_none() && crate::clickhouse::is_connection_error(&e) => {
                    Err(e)
                }
                Some(Err(e)) => {
                    let remaining = options
                        .timeout_ms
                        .saturating_sub(start.elapsed().as_millis() as u64);
                    if remaining < TIERED_COLD_MIN_TIMEOUT_MS {
                        return Err(e);
                    }
                    let opts = QueryOptions {
                        timeout_ms: remaining,
                        limit: options.limit,
                    };
                    let mut result = if hot.is_some() {
                        tracing::debug!(target: "tidx::query", error = %e, "tiered: clickhouse failed hot aggregate; falling back to postgres");
                        execute_query_postgres(pool, sql, signatures, &opts).await?
                    } else {
                        tracing::debug!(target: "tidx::query", error = %e, "tiered: clickhouse rejected query; falling back to pg_clickhouse");
                        execute_query_postgres_via_clickhouse(pool, sql, signatures, &opts).await?
                    };
                    result.engine = Some("tiered".to_string());
                    Ok(result)
                }
                None => {
                    // Native ClickHouse can't run it: a hot-window aggregate
                    // goes to plain PostgreSQL, as after a native failure.
                    let mut result = if hot.is_some() {
                        execute_query_postgres(pool, sql, signatures, options).await?
                    } else {
                        let mut result =
                            execute_query_postgres_via_clickhouse(pool, sql, signatures, options)
                                .await?;
                        // A split shape native ClickHouse can't run: restore
                        // NULL selectors as its cold arm would have.
                        if clickhouse.is_some()
                            && let Some(cols) = split_selector_null_cols(sql, signatures).await?
                        {
                            restore_null_selectors(&mut result, &cols);
                        }
                        result
                    };
                    result.engine = Some("tiered".to_string());
                    Ok(result)
                }
            }
        }
    }
}

/// Attempt the tiered fast path. `Ok(None)` = ineligible, use the FDW path.
async fn try_execute_tiered_split(
    pool: &Pool,
    clickhouse: Option<&crate::clickhouse::ClickHouseEngine>,
    cold_runs: bool,
    boundary: i64,
    sql: &str,
    signatures: &[&str],
    options: &QueryOptions,
) -> Result<Option<QueryResult>> {
    let start = Instant::now();

    // Without a native cold arm (cold_runs false), the hot arm alone serves
    // a page it fills; anything else goes to the fallback.
    let Some(plan) = prepare_blocking(sql, signatures, |sql, signatures| {
        Ok(plan_validated_tiered_split(sql, signatures))
    })
    .await?
    else {
        return Ok(None);
    };
    // Plain PG errors when an explicit SQL LIMIT streams more rows than the
    // API cap; the split would silently cap. Let the fallback decide.
    if plan.sql_limit.is_some_and(|l| l > options.limit) {
        return Ok(None);
    }

    let eff_limit = plan
        .sql_limit
        .map_or(options.limit, |l| l.min(options.limit));
    let budget = |start: &Instant| {
        options
            .timeout_ms
            .saturating_sub(start.elapsed().as_millis() as u64)
            .max(TIERED_COLD_MIN_TIMEOUT_MS)
    };

    // The hot arm always runs: it carries plain-PostgreSQL semantics, so any
    // error PostgreSQL would raise for this query surfaces even when cold
    // rows alone could fill the page.
    let (hot, cold) = if plan.cold_leads {
        // Ascending order: cold (ClickHouse) rows sort first. Run both arms
        // concurrently; cold may fill the page, hot back-fills the rest.
        let Some(ch) = clickhouse.filter(|_| cold_runs) else {
            return Ok(None);
        };
        let cold_sql = plan.arm_sql(false, boundary, Some(eff_limit));
        let hot_sql = plan.arm_sql(true, boundary, Some(eff_limit));
        let timeout_ms = budget(&start);
        let hot_options = QueryOptions {
            timeout_ms,
            limit: options.limit,
        };
        let cold_query = ch.query_user_with_settings(
            &cold_sql,
            signatures,
            timeout_ms,
            eff_limit.max(1),
            CH_QUERY_SETTINGS,
        );
        let hot_query = reserve_for_degrade(execute_query_postgres(
            pool,
            &hot_sql,
            signatures,
            &hot_options,
        ));
        let (mut cold_query, mut hot_query) = (Box::pin(cold_query), Box::pin(hot_query));
        // Handle the hot arm as soon as it settles, so a hot failure degrades
        // to the archive at once instead of first waiting out the cold arm.
        let cold_done = tokio::select! {
            hot = &mut hot_query => Err(hot),
            cold = &mut cold_query => Ok(cold),
        };
        let (cold, hot) = match cold_done {
            Ok(cold) => (Some(cold), hot_query.await),
            Err(hot) => (None, hot),
        };
        let hot = match hot {
            Ok(hot) => hot,
            Err(e) if is_retryable_hot_postgres_failure(&e) => {
                return degrade_split_to_clickhouse(
                    ch,
                    sql,
                    signatures,
                    &plan.selector_null_cols,
                    e,
                    options,
                    start,
                )
                .await
                .map(Some);
            }
            Err(e) => return Err(e),
        };
        let cold = match cold {
            Some(cold) => cold,
            None => cold_query.await,
        };
        let mut cold_raw = cold?;
        normalize_cold_result(&mut cold_raw, &plan.selector_null_cols);
        (hot, cold_raw.into())
    } else {
        // Descending or unordered: hot (PostgreSQL) rows first.
        let hot_sql = plan.arm_sql(true, boundary, Some(eff_limit.max(0)));
        let hot_query = execute_query_postgres(pool, &hot_sql, signatures, options);
        // Only hold back time for the archive fallback when one can run.
        let hot_result = if clickhouse.is_some() {
            reserve_for_degrade(hot_query).await
        } else {
            hot_query.await
        };
        let hot = match hot_result {
            Ok(hot) => hot,
            Err(e) if is_retryable_hot_postgres_failure(&e) => {
                let Some(ch) = clickhouse else {
                    return Err(e);
                };
                if !cold_runs {
                    // Native ClickHouse would reject this query too: serve
                    // it from the archive through the pg_clickhouse tables.
                    return degrade_split_to_fdw(
                        pool,
                        sql,
                        signatures,
                        &plan.selector_null_cols,
                        e,
                        options,
                        start,
                    )
                    .await
                    .map(Some);
                }
                return degrade_split_to_clickhouse(
                    ch,
                    sql,
                    signatures,
                    &plan.selector_null_cols,
                    e,
                    options,
                    start,
                )
                .await
                .map(Some);
            }
            Err(e) => return Err(e),
        };
        if hot.row_count as i64 >= eff_limit {
            return Ok(Some(finish_tiered(hot, None, false, eff_limit, start)));
        }
        // Hot under-filled: fill the remainder from the ClickHouse archive.
        let Some(ch) = clickhouse.filter(|_| cold_runs) else {
            return Ok(None);
        };
        let remaining = eff_limit - hot.row_count as i64;
        let cold_sql = plan.arm_sql(false, boundary, Some(remaining));
        let mut cold_raw = ch
            .query_user_with_settings(
                &cold_sql,
                signatures,
                budget(&start),
                remaining,
                CH_QUERY_SETTINGS,
            )
            .await?;
        normalize_cold_result(&mut cold_raw, &plan.selector_null_cols);
        (hot, cold_raw.into())
    };
    let cold: QueryResult = cold;

    // Column sets must line up to concatenate rows; a mismatch (shouldn't
    // happen for planned shapes — e.g. ClickHouse renaming an output column)
    // falls back to the FDW path for correctness. Exact comparison: the
    // planner already normalizes identifier case.
    let names_match = hot.columns.len() == cold.columns.len()
        && hot.columns.iter().zip(&cold.columns).all(|(a, b)| a == b);
    if !names_match && !hot.columns.is_empty() && !cold.columns.is_empty() {
        tracing::warn!(
            hot_cols = ?hot.columns,
            cold_cols = ?cold.columns,
            "tiered split arms returned mismatched columns; falling back to FDW path"
        );
        return Ok(None);
    }

    Ok(Some(finish_tiered(
        hot,
        Some(cold),
        plan.cold_leads,
        eff_limit,
        start,
    )))
}

/// Plan the tiered split of `sql`, or `None` when it is ineligible or the
/// fallback path would reject it.
fn plan_validated_tiered_split(sql: &str, signatures: &[&str]) -> Option<TieredSplit> {
    let mut events = Vec::with_capacity(signatures.len());
    for sig in signatures {
        // Let the fallback path surface signature parse errors.
        let Ok(parsed) = EventSignature::parse(sig) else {
            return None;
        };
        events.push(parsed);
    }
    let plan = plan_tiered_split(sql, &events)?;
    // Mirror the fallback's raw-SQL gates (LIMIT ALL, length, …): the arms
    // re-emit SQL from the AST, which would otherwise erase them.
    if apply_event_signature_ctes_tiered(sql, signatures)
        .and_then(|s| validate_query(&s))
        .is_err()
    {
        return None;
    }
    Some(plan)
}

/// Degraded split path: the hot PostgreSQL arm failed, so serve the original
/// query natively on the ClickHouse archive (dual-written, full history).
async fn degrade_split_to_clickhouse(
    ch: &crate::clickhouse::ClickHouseEngine,
    sql: &str,
    signatures: &[&str],
    selector_null_cols: &[usize],
    hot_err: anyhow::Error,
    options: &QueryOptions,
    start: Instant,
) -> Result<QueryResult> {
    tracing::warn!(target: "tidx::query", error = %hot_err, "tiered: hot arm failed; degrading split query to the clickhouse archive");
    let mut timeout_ms = options
        .timeout_ms
        .saturating_sub(start.elapsed().as_millis() as u64)
        .max(TIERED_COLD_MIN_TIMEOUT_MS);
    // The archive query stays within the request's shared deadline: once it
    // has passed, the request times out instead of starting a fresh query.
    if let Ok(remaining) = REQUEST_DEADLINE
        .try_with(|deadline| deadline.saturating_duration_since(tokio::time::Instant::now()))
    {
        if remaining.is_zero() {
            return Err(hot_err);
        }
        timeout_ms = timeout_ms.min((remaining.as_millis() as u64).max(1));
    }
    let mut raw = ch
        .query_user_with_settings(
            sql,
            signatures,
            timeout_ms,
            options.limit,
            CH_QUERY_SETTINGS,
        )
        .await
        .map_err(|ch_err| {
            anyhow!("tiered split failed on both arms: hot (postgres): {hot_err}; cold (clickhouse): {ch_err}")
        })?;
    normalize_cold_result(&mut raw, selector_null_cols);
    let mut result: QueryResult = raw.into();
    result.engine = Some("tiered".to_string());
    result.query_time_ms = Some(start.elapsed().as_secs_f64() * 1000.0);
    Ok(result)
}

/// The selector columns of the split plan for the query, or `None` when the
/// split planner rejects it. Plans on the blocking pool, as the split does.
async fn split_selector_null_cols(sql: &str, signatures: &[&str]) -> Result<Option<Vec<usize>>> {
    prepare_blocking(sql, signatures, |sql, signatures| {
        Ok(plan_validated_tiered_split(sql, signatures).map(|plan| plan.selector_null_cols))
    })
    .await
}

/// The archive stores missing selectors as '': restore NULL, as the native
/// cold arm does.
fn restore_null_selectors(result: &mut QueryResult, selector_null_cols: &[usize]) {
    for &i in selector_null_cols {
        for row in &mut result.rows {
            if let Some(cell) = row.get_mut(i)
                && matches!(&*cell, serde_json::Value::String(s) if s.is_empty())
            {
                *cell = serde_json::Value::Null;
            }
        }
    }
}

/// Degraded split path for a query native ClickHouse rejects: the hot
/// PostgreSQL arm failed, so serve the original query from the archive
/// through the pg_clickhouse foreign tables.
async fn degrade_split_to_fdw(
    pool: &Pool,
    sql: &str,
    signatures: &[&str],
    selector_null_cols: &[usize],
    hot_err: anyhow::Error,
    options: &QueryOptions,
    start: Instant,
) -> Result<QueryResult> {
    tracing::warn!(target: "tidx::query", error = %hot_err, "tiered: hot arm failed; degrading split query to pg_clickhouse");
    let opts = QueryOptions {
        timeout_ms: options
            .timeout_ms
            .saturating_sub(start.elapsed().as_millis() as u64)
            .max(TIERED_COLD_MIN_TIMEOUT_MS),
        limit: options.limit,
    };
    // The archive's own error (a timeout keeps its type); the hot one is
    // logged above.
    let mut result = execute_query_postgres_via_clickhouse(pool, sql, signatures, &opts).await?;
    restore_null_selectors(&mut result, selector_null_cols);
    result.engine = Some("tiered".to_string());
    result.query_time_ms = Some(start.elapsed().as_secs_f64() * 1000.0);
    Ok(result)
}

/// Assemble the stitched tiered result. Hot (PostgreSQL) column names win:
/// they are byte-identical to the plain-postgres engine's output.
fn finish_tiered(
    hot: QueryResult,
    cold: Option<QueryResult>,
    cold_leads: bool,
    limit: i64,
    start: Instant,
) -> QueryResult {
    let mut result = hot;
    if let Some(mut cold) = cold {
        if result.columns.is_empty() {
            result.columns = std::mem::take(&mut cold.columns);
        }
        if cold_leads {
            let hot_rows = std::mem::take(&mut result.rows);
            result.rows = cold.rows;
            result.rows.extend(hot_rows);
        } else {
            result.rows.extend(cold.rows);
        }
        result.rows.truncate(limit.max(0) as usize);
        result.row_count = result.rows.len();
    }
    result.engine = Some("tiered".to_string());
    result.query_time_ms = Some(start.elapsed().as_secs_f64() * 1000.0);
    result
}

/// PostgreSQL executing entirely over the `ch.*` pg_clickhouse foreign
/// tables: full ClickHouse archive through the PostgreSQL planner, no hot
/// PostgreSQL arm. Benchmarking reference against `tiered`.
pub async fn execute_query_postgres_via_clickhouse(
    pool: &Pool,
    sql: &str,
    signatures: &[&str],
    options: &QueryOptions,
) -> Result<QueryResult> {
    with_request_deadline(
        options,
        execute_query_postgres_via_clickhouse_inner(pool, sql, signatures, options),
    )
    .await
}

async fn execute_query_postgres_via_clickhouse_inner(
    pool: &Pool,
    sql: &str,
    signatures: &[&str],
    options: &QueryOptions,
) -> Result<QueryResult> {
    // Without the ch.* schema, bare table names would silently resolve to
    // public.* (plain PostgreSQL) — refuse instead.
    if !within_query_timeout(options, crate::db::tiered::is_bootstrapped(pool)).await? {
        return Err(anyhow!(
            "postgres-via-clickhouse requires tiered storage (ch.* foreign tables); enable tiered mode for this chain"
        ));
    }

    // ch.* exposes the same ClickHouse text representation as tiered.*.
    let limit = options.limit;
    let sql = prepare_blocking(sql, signatures, move |sql, signatures| {
        let sql = apply_event_signature_ctes_tiered(sql, signatures)?;
        validate_query(&sql)?;
        // Check the text that runs after the LIMIT rewrite, too.
        let sql = append_limit_if_missing(&sql, limit);
        crate::query::reject_postgres_lexer_mismatches(&sql)?;
        Ok(sql)
    })
    .await?;

    // ClickHouse aborts its scans strictly before PostgreSQL's
    // statement_timeout: a cancel mid pg_clickhouse scan double-frees and
    // restarts the server (upstream 0.3.x bug), so the FDW must never be
    // what PostgreSQL cancels.
    let ch_deadline_secs = (options.timeout_ms / 1000).max(1);
    // The request's tag reaches ClickHouse's query_log through the FDW; its
    // characters need no quoting in the settings list. Bound as a parameter
    // (set_config below) so the per-request value never enters statement
    // text, which would give pg_stat_statements an entry per request.
    let log_comment = crate::query::QueryTag::current()
        .map(|tag| format!(", log_comment {}", tag.comment()))
        .unwrap_or_default();
    let session_settings = format!(
        "join_use_nulls 1, group_by_use_nulls 1, final 0, \
         max_execution_time {ch_deadline_secs}{log_comment}"
    );
    let statement_timeout = format!(
        "SET LOCAL statement_timeout = {}",
        options.timeout_ms + FDW_STATEMENT_TIMEOUT_MARGIN_MS
    );
    run_pg_query(
        pool,
        &sql,
        &[],
        options,
        &[
            // Core tables resolve to ch.* FDW; public supplies abi_string().
            "SET LOCAL search_path = ch, public",
            // ch.* carries prune-boundary CHECKs for the tiered views; the
            // archive holds full history, so never let them prune scans here.
            "SET LOCAL constraint_exclusion = off",
            // Overrides run_pg_query's base statement_timeout (margin above).
            &statement_timeout,
        ],
        // `final 0` drops pg_clickhouse's default FINAL merge (costly
        // reads; native ClickHouse engine semantics instead).
        &[("pg_clickhouse.session_settings", &session_settings)],
        "postgres-via-clickhouse",
    )
    .await
}

/// `SELECT set_config('<name>', $1, true), …` for transaction-local settings
/// whose values are bound. Names come from code, never from requests.
fn set_config_statement(settings: &[(&str, &str)]) -> String {
    let calls: Vec<String> = settings
        .iter()
        .enumerate()
        .map(|(i, (name, _))| format!("set_config('{name}', ${}, true)", i + 1))
        .collect();
    format!("SELECT {}", calls.join(", "))
}

tokio::task_local! {
    // Snapshot this before dispatch: a dropped request can outlive its task-local scope.
    pub(crate) static QUERY_PERMIT: Arc<tokio::sync::OwnedSemaphorePermit>;
}

/// Keep the checkout and the API permit together until the statement is done.
/// During prepare we may also have a named statement without a driver handle.
struct QueryConnection {
    client: Option<deadpool_postgres::Client>,
    permit: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
    runtime: Option<tokio::runtime::Handle>,
    preparing: bool,
}

impl QueryConnection {
    fn cleanup(&mut self) -> QueryConnectionCleanup {
        QueryConnectionCleanup {
            client: self.client.take(),
            _permit: self.permit.take(),
        }
    }
}

impl Drop for QueryConnection {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take()
            && self.client.is_some()
        {
            let started = tokio::time::Instant::now();
            let reusable = !self.preparing;
            runtime.spawn(self.cleanup().drain(started, reusable));
        }
    }
}

/// Retire the session unless cleanup positively confirms it can be reused.
struct QueryConnectionCleanup {
    client: Option<deadpool_postgres::Client>,
    _permit: Option<Arc<tokio::sync::OwnedSemaphorePermit>>,
}

impl QueryConnectionCleanup {
    async fn verify_reuse(mut self, sql: String, started: tokio::time::Instant) {
        let client = self.client.as_ref().expect("checked-out client");
        let params: &[(&(dyn ToSql + Sync), Type)] = &[(&sql, Type::TEXT)];
        let check = client.query_typed_one(
            "SELECT NOT EXISTS (SELECT FROM pg_catalog.pg_prepared_statements WHERE statement = $1)",
            params,
        );
        let deadline = started + crate::db::POOL_RECYCLE_TIMEOUT;
        if let Ok(Ok(row)) = tokio::time::timeout_at(deadline, check).await
            && row.try_get(0).unwrap_or(false)
        {
            // Confirmed clean. Dropping the checkout returns it to the pool.
            drop(self.client.take());
        } else {
            self.drain(started, false).await;
        }
    }

    async fn drain(mut self, started: tokio::time::Instant, reusable: bool) {
        // Even the plain PostgreSQL route can read foreign tables. Cancelling
        // during a pg_clickhouse scan can crash PostgreSQL. Instead, wait for
        // ReadyForQuery after the queued rollback, keeping the permit and slot.
        let client = self.client.as_ref().expect("checked-out client");
        match wait_for_query_drain(started, client.batch_execute("")).await {
            Ok(Ok(())) if reusable => drop(self.client.take()),
            // An interrupted prepare may have leaked a named statement.
            Ok(Ok(())) => {}
            Ok(Err(error)) => tracing::debug!(%error, "could not drain PostgreSQL connection"),
            Err(_) => {
                tracing::warn!("retiring unresponsive PostgreSQL connection after drain deadline");
            }
        }
    }
}

async fn wait_for_query_drain<F: Future>(
    started: tokio::time::Instant,
    drain: F,
) -> Result<F::Output, tokio::time::error::Elapsed> {
    // A proxy can keep TCP alive without delivering protocol replies.
    // Retire the connection after the 60s server limit plus 10s grace.
    tokio::time::timeout_at(started + Duration::from_secs(70), drain).await
}

impl Drop for QueryConnectionCleanup {
    fn drop(&mut self) {
        if let Some(client) = self.client.take() {
            drop(deadpool_postgres::Client::take(client));
        }
    }
}

tokio::task_local! {
    /// One deadline for every pre-query step of a request that takes
    /// several (tiered, postgres-via-clickhouse), so their waits share one
    /// `timeout_ms` budget instead of each getting a fresh one.
    static REQUEST_DEADLINE: tokio::time::Instant;
}

/// Run `fut` with a shared deadline `timeout_ms` from now for its
/// [`within_query_timeout`] steps.
async fn with_request_deadline<T>(
    options: &QueryOptions,
    fut: impl std::future::Future<Output = T>,
) -> T {
    let own = tokio::time::Instant::now() + std::time::Duration::from_millis(options.timeout_ms);
    // A nested call (e.g. a pg_clickhouse fallback) keeps the outer
    // request's earlier deadline.
    let deadline = REQUEST_DEADLINE
        .try_with(|shared| (*shared).min(own))
        .unwrap_or(own);
    // Boxed: the wrapped query futures are large, and the scope would
    // otherwise inline them into every caller's future.
    REQUEST_DEADLINE.scope(deadline, Box::pin(fut)).await
}

/// Run a split's hot arm with its pool waits ending before the request's
/// shared deadline, so a busy pool still leaves the archive fallback time to
/// run. The reserve is `TIERED_COLD_MIN_TIMEOUT_MS`, or half the time left
/// when that is shorter, so short request budgets still give the hot arm a
/// chance to run.
async fn reserve_for_degrade<T>(fut: impl std::future::Future<Output = T>) -> T {
    match REQUEST_DEADLINE.try_with(|deadline| *deadline) {
        Ok(deadline) => {
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let reserve =
                std::time::Duration::from_millis(TIERED_COLD_MIN_TIMEOUT_MS).min(remaining / 2);
            REQUEST_DEADLINE
                .scope(deadline - reserve, Box::pin(fut))
                .await
        }
        Err(_) => fut.await,
    }
}

/// Runs a step that checks out a pooled connection before the query itself,
/// giving up when the query's timeout runs out first, or the request's shared
/// deadline when one is set. That is reported as a
/// busy pool with the "Query timeout" message the API maps to 408.
async fn within_query_timeout<T>(
    options: &QueryOptions,
    step: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    let own = tokio::time::Instant::now() + std::time::Duration::from_millis(options.timeout_ms);
    let deadline = REQUEST_DEADLINE
        .try_with(|shared| (*shared).min(own))
        .unwrap_or(own);
    let timed_out = || {
        Err(anyhow::Error::new(PostgresQueryFailure::Unavailable {
            message: "Query timeout".to_string(),
        }))
    };
    // Already past the deadline: don't start the step at all, so a pool
    // checkout never takes a connection only to drop it mid-recycle.
    if deadline <= tokio::time::Instant::now() {
        return timed_out();
    }
    tokio::time::timeout_at(deadline, step)
        .await
        .unwrap_or_else(|_| timed_out())
}

/// Run prepared SQL on PostgreSQL and stream the result rows into a
/// [`QueryResult`]. `params` are bound to the query's `$n` placeholders, and
/// `session_setup` statements (e.g. `SET LOCAL …`) run inside the
/// transaction before the query.
async fn run_pg_query(
    pool: &Pool,
    sql: &str,
    params: &[(&(dyn ToSql + Sync), Type)],
    options: &QueryOptions,
    session_setup: &[&str],
    bound_settings: &[(&str, &str)],
    engine: &str,
) -> Result<QueryResult> {
    let sql = bound_row_size(sql)?;
    // Waiting for a pooled connection is bounded by the query's timeout too.
    // Running out of it there is a busy pool, like a pool wait timeout: the
    // tiered route still falls back, and the API reports the timeout.
    let client = within_query_timeout(options, async {
        pool.get().await.map_err(|e| {
            anyhow::Error::new(PostgresQueryFailure::Unavailable {
                message: e.to_string(),
            })
        })
    })
    .await?;
    let mut conn = QueryConnection {
        client: Some(client),
        permit: QUERY_PERMIT.try_with(Arc::clone).ok(),
        runtime: None,
        preparing: false,
    };
    let tx = conn
        .client
        .as_mut()
        .expect("checked-out client")
        .build_transaction()
        .read_only(true)
        .start()
        .await
        .map_err(classify_postgres_error)?;

    let mut setup = format!("SET LOCAL statement_timeout = {}", options.timeout_ms);
    // Transaction-local settings whose values vary per request, such as the
    // request's tag (application_name, shown in pg_stat_activity and logs as
    // %a). Their values are bound parameters of one set_config statement, so
    // its text stays the same and pg_stat_statements keeps one entry for it.
    let application_name = crate::query::QueryTag::current().map(|tag| tag.application_name());
    let mut bound: Vec<(&str, &str)> = Vec::with_capacity(bound_settings.len() + 1);
    if let Some(name) = &application_name {
        bound.push(("application_name", name));
    }
    bound.extend_from_slice(bound_settings);
    let set_config_sql = (!bound.is_empty()).then(|| set_config_statement(&bound));
    let set_config_params: Vec<(&(dyn ToSql + Sync), Type)> = bound
        .iter()
        .map(|(_, value)| (value as &(dyn ToSql + Sync), Type::TEXT))
        .collect();
    for stmt in session_setup {
        setup.push_str(";\n");
        setup.push_str(stmt);
    }

    let start = Instant::now();
    let timeout = std::time::Duration::from_millis(options.timeout_ms + 100);
    let limit = options.limit as usize;
    let result = tokio::time::timeout(timeout, async {
        // The settings and the prepare go out together instead of one round
        // trip each. A request is sent on its first poll and PostgreSQL runs
        // requests in arrival order, so the settings apply before the query
        // is parsed. Resolve result types before executing: query_typed_raw
        // can deadlock discovering a composite type behind unread data rows.
        let setup = tx.batch_execute(&setup);
        let set_config = async {
            match &set_config_sql {
                Some(sql) => tx.query_typed(sql, &set_config_params).await.map(drop),
                None => Ok(()),
            }
        };
        let param_types: Vec<Type> = params.iter().map(|(_, ty)| ty.clone()).collect();
        let prepare = tx.prepare_typed(&sql, &param_types);
        futures::pin_mut!(setup, set_config, prepare);
        let setup_sent = futures::poll!(setup.as_mut());
        let set_config_sent = futures::poll!(set_config.as_mut());
        conn.runtime = Some(tokio::runtime::Handle::current());
        conn.preparing = true;
        let prepare_sent = futures::poll!(prepare.as_mut());
        match setup_sent {
            Poll::Ready(result) => result?,
            Poll::Pending => setup.await?,
        }
        match set_config_sent {
            Poll::Ready(result) => result?,
            Poll::Pending => set_config.await?,
        }
        let statement = match prepare_sent {
            Poll::Ready(result) => result?,
            Poll::Pending => prepare.await?,
        };
        conn.preparing = false;
        let columns: Vec<String> = statement
            .columns()
            .iter()
            .map(|column| column.name().to_string())
            .collect();
        let stream = tx
            .query_raw(&statement, params.iter().map(|(value, _)| *value))
            .await?;
        futures::pin_mut!(stream);
        let mut rows = Vec::new();
        let mut result_bytes = 0usize;
        let mut result_cells = 0usize;
        let mut json_budget = JSON_NODE_LIMIT;
        let mut wire_bytes = 0usize;

        while let Some(row) = stream.try_next().await? {
            if rows.len() >= limit {
                return Err(anyhow!("Query returned more than {limit} rows"));
            }
            result_cells = add_result_cells(result_cells, columns.len())?;
            // The driver already buffered the row, so its wire size is known
            // before any cell is formatted. Every cell counts against the wire
            // budget, including those of types that format as null.
            let mut row_wire_bytes = 0usize;
            for i in 0..columns.len() {
                row_wire_bytes = row_wire_bytes.saturating_add(raw_cell_len(&row, i)?);
            }
            wire_bytes = add_wire_bytes(wire_bytes, row_wire_bytes)?;
            // Sized exactly, unlike a `collect` through `Result`, so the row
            // holds no spare capacity for the rest of the request.
            let mut row_values = Vec::with_capacity(columns.len());
            for i in 0..columns.len() {
                row_values.push(try_format_column_json(&row, i, &mut json_budget)?);
            }
            result_bytes = result_bytes.saturating_add(row_result_bytes(&row_values));
            if result_bytes > MAX_QUERY_RESULT_BYTES {
                return Err(result_too_large());
            }
            rows.push(row_values);
        }

        Ok::<_, anyhow::Error>((columns, rows))
    })
    .await;

    let (columns, result_rows) = match result {
        Ok(Ok(result)) => {
            metrics::record_query_duration(start.elapsed());
            result
        }
        Ok(Err(e)) => {
            // Report the query error immediately. The pool's reuse check has
            // its own budget and keeps the checkout until it is safe to reuse.
            if e.downcast_ref::<tokio_postgres::Error>()
                .is_some_and(|e| e.as_db_error().is_some())
            {
                if !conn.preparing {
                    // PostgreSQL itself finished the statement with an error.
                    // No cancellation or session retirement is needed.
                    conn.runtime = None;
                    return Err(classify_query_execution_error(e));
                }
                // Dropping the transaction queues ROLLBACK before the check.
                drop(tx);
                let cleanup = conn.cleanup();
                tokio::spawn(cleanup.verify_reuse(sql, tokio::time::Instant::now()));
            }
            return Err(classify_query_execution_error(e));
        }
        Err(_) => return Err(PostgresQueryFailure::Timeout.into()),
    };

    tx.commit().await.map_err(classify_postgres_error)?;
    conn.runtime = None;

    let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
    let row_count = result_rows.len();
    metrics::record_query_rows(row_count as u64);

    Ok(QueryResult {
        columns,
        rows: result_rows,
        row_count,
        engine: Some(engine.to_string()),
        query_time_ms: Some(elapsed_ms),
    })
}

/// Wraps `sql` so that PostgreSQL itself refuses to send a row larger than
/// [`MAX_QUERY_RESULT_BYTES`]. The driver buffers a whole row before any of the
/// result limits can look at it, and the validator allows aggregates and
/// concatenation whose single value may reach PostgreSQL's 1 GB limit.
///
/// The row is measured as the text of its whole-row reference, which is close to
/// what the response charges for it (`bytea` is hex in both). Notes on the
/// shape:
///
/// - `alias.*` is a whole-row reference. A bare `alias::text` would resolve to a
///   column of the public query that has the alias as its name.
/// - It is not `pg_column_size`, which reports the compressed size of stored
///   TOAST values: `SELECT input, input, ... FROM txs` over compressible calldata
///   would be badly undercounted.
/// - PostgreSQL has no builtin that raises an error with a chosen message, so
///   the failing branch casts a text to `boolean`, which fails with SQLSTATE
///   22P02 and the text in its message (see [`is_row_too_large`]). The text must
///   not be constant: PostgreSQL folds immutable expressions in a `CASE` arm at
///   plan time, which would fail every query.
///
/// The subquery keeps `ORDER BY`, `LIMIT`, CTEs and set operations of `sql`
/// intact and unflattened. The limit is formatted into the text, which stays
/// the same for every request, so `pg_stat_statements` keeps one entry per query.
///
/// A trailing `;` would end the subquery early, and the validator accepts
/// semicolons around the statement, so they are cut off first.
fn bound_row_size(sql: &str) -> Result<String> {
    let tokens = Tokenizer::new(&GenericDialect {}, sql)
        .tokenize_with_location()
        .map_err(|e| anyhow!("SQL parse error: {e}"))?;
    let code: Vec<_> = tokens
        .iter()
        .filter(|token| !matches!(token.token, Token::Whitespace(_)))
        .collect();
    let (Some(first), Some(last)) = (
        code.iter()
            .position(|token| token.token != Token::SemiColon),
        code.iter()
            .rposition(|token| token.token != Token::SemiColon),
    ) else {
        return Err(anyhow!("Empty query"));
    };
    // Whitespace and comments around the statement stay: they cannot break the
    // subquery, as the closing parenthesis follows a newline.
    let locate = |location| {
        crate::query::byte_index_for_location(sql, location)
            .ok_or_else(|| anyhow!("Failed to locate the statement"))
    };
    let start = if first == 0 {
        0
    } else {
        locate(code[first].span.start)?
    };
    let end = if last + 1 == code.len() {
        sql.len()
    } else {
        locate(code[last].span.end)?
    };
    let sql = &sql[start..end];
    let alias = BOUNDED_ROW_ALIAS;
    let marker = ROW_TOO_LARGE_MARKER;

    Ok(format!(
        "SELECT * FROM (\n{sql}\n) AS {alias}\n\
         WHERE CASE WHEN octet_length(({alias}.*)::text) <= {MAX_QUERY_RESULT_BYTES} THEN true\n\
         ELSE ('{marker} ' || octet_length(({alias}.*)::text))::boolean END"
    ))
}

fn append_limit_if_missing(sql: &str, limit: i64) -> String {
    use sqlparser::dialect::GenericDialect;
    use sqlparser::parser::Parser;

    let dialect = GenericDialect {};
    if let Ok(stmts) = Parser::parse_sql(&dialect, sql) {
        if let Some(sqlparser::ast::Statement::Query(query)) = stmts.first() {
            if query.limit_clause.is_none() {
                return format!("{sql}\nLIMIT {limit}");
            }
        }
    }
    sql.to_string()
}

pub fn format_column_json(row: &tokio_postgres::Row, idx: usize) -> serde_json::Value {
    try_format_column_json(row, idx, &mut { JSON_NODE_LIMIT }).unwrap_or(serde_json::Value::Null)
}

// The wire budget alone does not bound the heap size of tiny nested values.
// Charge containers and separators before allocating the result tree.
const JSON_NODE_LIMIT: usize = 100_000;
fn decode_pg_json(raw: &str, budget: &mut usize) -> Result<serde_json::Value> {
    use jiter::{Jiter, Peek};
    use serde_json::Value;

    // Advance one cursor through the cell. Never parse a nested subtree again
    // or interpret an ordinary object key as a serde_json marker.
    fn value(input: &mut Jiter<'_>, peek: Peek, depth: usize, budget: &mut usize) -> Result<Value> {
        *budget = budget.checked_sub(1).ok_or_else(result_too_large)?;
        if matches!(peek, Peek::Array | Peek::Object) {
            anyhow::ensure!(depth < 48, "JSON nesting exceeds 48 levels");
        }
        Ok(match peek {
            Peek::Object => {
                let mut out = serde_json::Map::new();
                let mut next = input.known_object()?;
                while let Some(key) = next {
                    let key = key.to_owned();
                    let item = input.peek()?;
                    out.insert(key, value(input, item, depth + 1, budget)?);
                    next = input.next_key()?;
                }
                Value::Object(out)
            }
            Peek::Array => {
                let mut out = Vec::new();
                let mut next = input.known_array()?;
                while let Some(item) = next {
                    out.push(value(input, item, depth + 1, budget)?);
                    next = input.array_step()?;
                }
                Value::Array(out)
            }
            Peek::Null => {
                input.known_null()?;
                Value::Null
            }
            Peek::True | Peek::False => Value::Bool(input.known_bool(peek)?),
            Peek::String => Value::String(input.known_str()?.to_owned()),
            _ => {
                let s = std::str::from_utf8(input.known_number_bytes(peek)?)?;
                match serde_json::from_str::<serde_json::Number>(s) {
                    Ok(n)
                        if n.to_string() == s
                            && n.as_f64()
                                .is_some_and(|v| v.abs() <= 9_007_199_254_740_991.0) =>
                    {
                        Value::Number(n)
                    }
                    _ => Value::String(s.to_owned()),
                }
            }
        })
    }
    let mut input = Jiter::new(raw.as_bytes());
    let peek = input.peek()?;
    let decoded = value(&mut input, peek, 0, budget)?;
    input.finish()?;
    Ok(decoded)
}

/// Cells decode as `Option<T>` so NULLs don't allocate a `WasNull` error.
/// Dispatching on the built-in [`Type`] rather than the type name is
/// equivalent: none of these decoders accept a custom type that merely shares
/// a built-in's name, so such columns were already NULL.
fn try_format_column_json(
    row: &tokio_postgres::Row,
    idx: usize,
    json_budget: &mut usize,
) -> Result<serde_json::Value> {
    let value = match *row.columns()[idx].type_() {
        Type::JSON | Type::JSONB => match row
            .try_get::<_, Option<postgres_types::Json<&serde_json::value::RawValue>>>(idx)?
        {
            None => serde_json::Value::Null,
            Some(raw) => decode_pg_json(raw.0.get(), json_budget)?,
        },
        Type::INT2 => row
            .try_get::<_, Option<i16>>(idx)
            .ok()
            .flatten()
            .map_or(serde_json::Value::Null, |v| {
                serde_json::Value::Number(v.into())
            }),
        Type::INT4 => row
            .try_get::<_, Option<i32>>(idx)
            .ok()
            .flatten()
            .map_or(serde_json::Value::Null, |v| {
                serde_json::Value::Number(v.into())
            }),
        Type::INT8 => row
            .try_get::<_, Option<i64>>(idx)
            .ok()
            .flatten()
            .map_or(serde_json::Value::Null, |v| {
                serde_json::Value::Number(v.into())
            }),
        Type::NUMERIC => row
            .try_get::<_, Option<numeric::PgNumericText>>(idx)?
            .and_then(|v| v.0)
            .map_or(serde_json::Value::Null, serde_json::Value::String),
        // Widen via the shortest decimal so 1.1::float4 is 1.1, as PostgreSQL
        // prints it, rather than 1.100000023841858.
        Type::FLOAT4 => row
            .try_get::<_, Option<f32>>(idx)
            .ok()
            .flatten()
            .and_then(|v| v.to_string().parse::<f64>().ok())
            .and_then(serde_json::Number::from_f64)
            .map_or(serde_json::Value::Null, serde_json::Value::Number),
        Type::FLOAT8 => row
            .try_get::<_, Option<f64>>(idx)
            .ok()
            .flatten()
            .and_then(serde_json::Number::from_f64)
            .map_or(serde_json::Value::Null, serde_json::Value::Number),
        Type::BYTEA => match row.try_get::<_, Option<&[u8]>>(idx) {
            Ok(Some(v)) if v.len() > MAX_CELL_BYTES => {
                return Err(anyhow!(
                    "Query result cell exceeded {} bytes",
                    MAX_CELL_BYTES
                ));
            }
            Ok(Some(v)) => serde_json::Value::String(alloy::hex::encode_prefixed(v)),
            _ => serde_json::Value::Null,
        },
        Type::TEXT | Type::VARCHAR | Type::BPCHAR | Type::NAME => {
            match row.try_get::<_, Option<&str>>(idx) {
                Ok(Some(v)) if v.len() > MAX_CELL_BYTES => {
                    return Err(anyhow!(
                        "Query result cell exceeded {} bytes",
                        MAX_CELL_BYTES
                    ));
                }
                Ok(Some(v)) => serde_json::Value::String(v.to_string()),
                _ => serde_json::Value::Null,
            }
        }
        Type::TIMESTAMPTZ => row
            .try_get::<_, Option<DateTime<Utc>>>(idx)
            .ok()
            .flatten()
            .map_or(serde_json::Value::Null, |v| {
                serde_json::Value::String(v.to_rfc3339())
            }),
        // Zoneless; read as UTC so it formats like timestamptz and ClickHouse
        // DateTime columns (e.g. `block_timestamp AT TIME ZONE 'UTC'`).
        Type::TIMESTAMP => row
            .try_get::<_, Option<chrono::NaiveDateTime>>(idx)
            .ok()
            .flatten()
            .map_or(serde_json::Value::Null, |v| {
                serde_json::Value::String(v.and_utc().to_rfc3339())
            }),
        Type::BOOL => row
            .try_get::<_, Option<bool>>(idx)
            .ok()
            .flatten()
            .map_or(serde_json::Value::Null, serde_json::Value::Bool),
        _ => serde_json::Value::Null,
    };

    Ok(value)
}

/// Exact size of `value` as `serde_json` serializes it, the encoder of API
/// responses: quotes, escapes and separators included.
fn estimated_json_value_bytes(value: &serde_json::Value) -> usize {
    let mut count = ByteCount(0);
    // Serializing a `Value` into a counter cannot fail; if it ever did, charge
    // everything so the result is rejected.
    match serde_json::to_writer(&mut count, value) {
        Ok(()) => count.0,
        Err(_) => usize::MAX,
    }
}

pub fn format_column_string(row: &tokio_postgres::Row, idx: usize) -> String {
    match format_column_json(row, idx) {
        serde_json::Value::Null => "NULL".to_string(),
        serde_json::Value::String(s) => s,
        serde_json::Value::Number(n) => n.to_string(),
        serde_json::Value::Bool(b) => b.to_string(),
        other => other.to_string(),
    }
}

fn classify_query_execution_error(error: anyhow::Error) -> anyhow::Error {
    let error = match error.downcast::<tokio_postgres::Error>() {
        Ok(error) => {
            let oversized = error
                .as_db_error()
                .is_some_and(|db| is_row_too_large(db.code(), db.message()));
            if !oversized {
                return classify_postgres_error(error);
            }
            row_too_large()
        }
        Err(error) => error,
    };
    PostgresQueryFailure::Processing {
        message: format!("Query error: {}", sanitize_db_error(&format!("{error:#}"))),
    }
    .into()
}

/// Whether a database error is the one [`bound_row_size`] raises for an
/// oversized row. A public query that casts text containing the marker to
/// `boolean` itself is reported the same way, which does no harm.
fn is_row_too_large(code: &SqlState, message: &str) -> bool {
    code == &SqlState::INVALID_TEXT_REPRESENTATION && message.contains(ROW_TOO_LARGE_MARKER)
}

fn classify_postgres_error(error: tokio_postgres::Error) -> anyhow::Error {
    let Some(db) = error.as_db_error() else {
        return PostgresQueryFailure::Unavailable {
            message: error.to_string(),
        }
        .into();
    };
    if db.code() == &SqlState::QUERY_CANCELED {
        return PostgresQueryFailure::Timeout.into();
    }
    PostgresQueryFailure::Database {
        code: db.code().clone(),
        message: format!(
            "Query error: {}",
            sanitize_db_error(&format!("{} ({})", db.message(), db.code().code()))
        ),
    }
    .into()
}

fn is_retryable_hot_postgres_failure(error: &anyhow::Error) -> bool {
    match error.downcast_ref::<PostgresQueryFailure>() {
        Some(PostgresQueryFailure::Unavailable { .. }) => true,
        Some(PostgresQueryFailure::Database { code, .. }) => {
            let code = code.code();
            code.starts_with("08")
                || matches!(code, "42P01" | "57P01" | "57P02" | "57P03" | "57P04")
        }
        _ => false,
    }
}

/// Sanitize database error messages to prevent information leakage.
///
/// Removes file paths, internal schema details, and other sensitive info
/// while preserving useful error context for debugging.
pub(crate) fn sanitize_db_error(error: &str) -> String {
    // Truncate very long errors on a char boundary (byte 500 may split a
    // multi-byte character).
    let error = if error.len() > 500 {
        let mut end = 500;
        while !error.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}...", &error[..end])
    } else {
        error.to_string()
    };

    // Remove file paths (Unix and Windows)
    let error = regex_lite::Regex::new(r"(/[a-zA-Z0-9_./-]+|[A-Z]:\\[a-zA-Z0-9_.\\ -]+)")
        .map(|re| re.replace_all(&error, "[path]").to_string())
        .unwrap_or(error);

    // Remove potential connection strings
    let error = regex_lite::Regex::new(r"postgres://[^\s]+")
        .map(|re| re.replace_all(&error, "[connection]").to_string())
        .unwrap_or(error);

    // Remove IP addresses
    let error = regex_lite::Regex::new(r"\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}(:\d+)?")
        .map(|re| re.replace_all(&error, "[address]").to_string())
        .unwrap_or(error);

    error
}

/// Adds one row of `columns` cells to the `total` cells of a result, failing
/// once the result would hold more than [`MAX_QUERY_CELLS`].
fn add_result_cells(total: usize, columns: usize) -> Result<usize> {
    total
        .checked_add(columns)
        .filter(|cells| *cells <= MAX_QUERY_CELLS)
        .ok_or_else(|| anyhow!("Query result exceeded {} cells", MAX_QUERY_CELLS))
}

/// Adds one row's `row_wire_bytes` to the `total` read from the database so
/// far, failing once the result would exceed [`MAX_QUERY_WIRE_BYTES`].
fn add_wire_bytes(total: usize, row_wire_bytes: usize) -> Result<usize> {
    total
        .checked_add(row_wire_bytes)
        .filter(|bytes| *bytes <= MAX_QUERY_WIRE_BYTES)
        .ok_or_else(|| {
            anyhow!(
                "Query read more than {} bytes from the database",
                MAX_QUERY_WIRE_BYTES
            )
        })
}

/// Wire length of the cell at `idx`, failing if it exceeds [`MAX_CELL_BYTES`].
/// Unlike [`try_format_column_json`], this bounds every column type.
fn raw_cell_len(row: &tokio_postgres::Row, idx: usize) -> Result<usize> {
    let RawCell(len) = row.try_get(idx)?;
    check_cell_len(len)
}

fn check_cell_len(len: usize) -> Result<usize> {
    if len > MAX_CELL_BYTES {
        return Err(anyhow!(
            "Query result cell exceeded {} bytes",
            MAX_CELL_BYTES
        ));
    }
    Ok(len)
}

/// Bytes charged against [`MAX_QUERY_RESULT_BYTES`] for one row: the exact
/// JSON size of each cell, so an escape-heavy string is charged what it
/// serializes to and a cell formatted as null only its `null`. The row's
/// brackets, the commas between its cells and the comma after the row are
/// counted, so the charges of all rows add up to the size of the response's
/// `rows` array, give or take the array's own two brackets.
fn row_result_bytes(values: &[serde_json::Value]) -> usize {
    let structure = 2 + values.len().saturating_sub(1) + 1;
    values
        .iter()
        .map(estimated_json_value_bytes)
        .fold(structure, usize::saturating_add)
}

fn result_too_large() -> anyhow::Error {
    anyhow!("Query result exceeded {} bytes", MAX_QUERY_RESULT_BYTES)
}

fn row_too_large() -> anyhow::Error {
    anyhow!("Query result row exceeded {} bytes", MAX_QUERY_RESULT_BYTES)
}

/// A cell's wire length, read from any column type and from NULLs.
struct RawCell(usize);

impl FromSql<'_> for RawCell {
    fn from_sql(_: &Type, raw: &[u8]) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(raw.len()))
    }

    fn from_sql_null(_: &Type) -> Result<Self, Box<dyn std::error::Error + Sync + Send>> {
        Ok(Self(0))
    }

    fn accepts(_: &Type) -> bool {
        true
    }
}

/// Counts the bytes written to it.
struct ByteCount(usize);

impl std::io::Write for ByteCount {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 = self.0.saturating_add(buf.len());
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::query::EventSignature;
    use insta::assert_snapshot;
    use serde_json::{Value as J, json};

    #[tokio::test(start_paused = true)]
    async fn split_does_not_degrade_past_the_request_deadline() {
        let config = crate::config::ClickHouseConfig {
            enabled: true,
            url: "http://127.0.0.1:1".to_string(),
            database: Some("default".to_string()),
            ..Default::default()
        };
        let ch = crate::clickhouse::ClickHouseEngine::new(&config, 4217).unwrap();
        let options = QueryOptions {
            timeout_ms: 1_000,
            ..QueryOptions::default()
        };
        let err = with_request_deadline(&options, async {
            tokio::time::sleep(std::time::Duration::from_millis(1_500)).await;
            degrade_split_to_clickhouse(
                &ch,
                "SELECT 1",
                &[],
                &[],
                anyhow!("Query timeout"),
                &options,
                Instant::now(),
            )
            .await
        })
        .await
        .unwrap_err();
        assert_eq!(err.to_string(), "Query timeout");
    }

    #[tokio::test(start_paused = true)]
    async fn hot_arm_pool_wait_leaves_time_for_the_archive_fallback() {
        let options = QueryOptions {
            timeout_ms: 1_000,
            ..QueryOptions::default()
        };
        let remaining = with_request_deadline(&options, async {
            let waited = reserve_for_degrade(within_query_timeout(&options, async {
                std::future::pending::<Result<()>>().await
            }))
            .await;
            assert!(waited.is_err());
            REQUEST_DEADLINE
                .with(|deadline| deadline.saturating_duration_since(tokio::time::Instant::now()))
        })
        .await;
        assert_eq!(
            remaining,
            std::time::Duration::from_millis(TIERED_COLD_MIN_TIMEOUT_MS)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn hot_arm_keeps_half_of_a_short_request_budget() {
        let options = QueryOptions {
            timeout_ms: 200,
            ..QueryOptions::default()
        };
        let (ran, remaining) = with_request_deadline(&options, async {
            let ran = reserve_for_degrade(within_query_timeout(&options, async {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                Ok(())
            }))
            .await;
            let waited = reserve_for_degrade(within_query_timeout(&options, async {
                std::future::pending::<Result<()>>().await
            }))
            .await;
            assert!(waited.is_err());
            let remaining = REQUEST_DEADLINE
                .with(|deadline| deadline.saturating_duration_since(tokio::time::Instant::now()));
            (ran, remaining)
        })
        .await;
        assert!(ran.is_ok());
        assert_eq!(remaining, std::time::Duration::from_millis(75));
    }

    #[tokio::test(start_paused = true)]
    async fn expired_request_deadline_skips_the_step() {
        let options = QueryOptions {
            timeout_ms: 1_000,
            ..QueryOptions::default()
        };
        let polled = std::sync::atomic::AtomicBool::new(false);
        let result = with_request_deadline(&options, async {
            tokio::time::sleep(std::time::Duration::from_millis(1_500)).await;
            within_query_timeout(&options, async {
                polled.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(())
            })
            .await
        })
        .await;
        assert!(result.is_err());
        assert!(!polled.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    #[ignore = "requires DATABASE_URL pointing to a test PostgreSQL instance"]
    async fn fdw_timeout_keeps_permit_until_statement_finishes() {
        // Exercise the FDW timeout policy on a real backend without requiring
        // pg_clickhouse: PostgreSQL's deadline exceeds the client's by 5s.
        let pool = crate::db::connect_pool(&std::env::var("DATABASE_URL").unwrap(), 2)
            .await
            .unwrap();
        let permits = Arc::new(tokio::sync::Semaphore::new(1));
        let permit = Arc::new(permits.clone().acquire_owned().await.unwrap());
        let options = QueryOptions {
            timeout_ms: 100,
            limit: 1,
        };
        let result = QUERY_PERMIT
            .scope(
                permit,
                run_pg_query(
                    &pool,
                    "SELECT 1 FROM pg_sleep(1)",
                    &[],
                    &options,
                    &["SET LOCAL statement_timeout = 5100"],
                    &[],
                    "postgres-via-clickhouse",
                ),
            )
            .await;
        assert_eq!(result.unwrap_err().to_string(), "Query timeout");
        assert!(
            tokio::time::timeout(Duration::from_millis(200), permits.acquire())
                .await
                .is_err()
        );
        let _next = tokio::time::timeout(Duration::from_secs(3), permits.acquire())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pool.status().available, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn stalled_query_drain_is_bounded() {
        let drain = wait_for_query_drain(tokio::time::Instant::now(), std::future::pending::<()>());
        tokio::pin!(drain);
        tokio::time::advance(Duration::from_secs(69)).await;
        assert!(futures::poll!(drain.as_mut()).is_pending());
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(matches!(futures::poll!(drain), Poll::Ready(Err(_))));
    }

    // ========================================================================
    // Tiered cold-arm normalization
    // ========================================================================

    fn ch_result(column_types: &[&str], rows: Vec<Vec<J>>) -> crate::clickhouse::QueryResult {
        crate::clickhouse::QueryResult {
            columns: (0..column_types.len()).map(|i| format!("c{i}")).collect(),
            column_types: column_types.iter().map(ToString::to_string).collect(),
            row_count: rows.len(),
            rows,
            engine: None,
            query_time_ms: None,
        }
    }

    #[test]
    fn normalize_cold_converts_int64_and_datetime() {
        let mut r = ch_result(
            &[
                "Int64",
                "Nullable(Int64)",
                "UInt64",
                "DateTime64(3, 'UTC')",
                "UInt256",
                "UInt256",
            ],
            vec![vec![
                json!("42"),
                J::Null,
                json!("18446744073709551615"),
                // CH `date_time_output_format=iso` emits Z-suffixed strings.
                json!("2025-06-01T12:30:45.123Z"),
                json!("1000000000000000000"),
                json!(
                    "115792089237316195423570985008687907853269984665640564039457584007913129639935"
                ),
            ]],
        );
        normalize_cold_result(&mut r, &[]);
        assert_eq!(r.rows[0][0], json!(42));
        assert_eq!(r.rows[0][1], J::Null);
        assert_eq!(r.rows[0][2], json!(18_446_744_073_709_551_615_u64));
        // RFC 3339 in UTC, matching PG timestamptz serialization.
        assert_eq!(r.rows[0][3], json!("2025-06-01T12:30:45.123+00:00"));
        assert_eq!(r.rows[0][4], json!("1000000000000000000"));
        assert_eq!(
            r.rows[0][5],
            json!("115792089237316195423570985008687907853269984665640564039457584007913129639935")
        );
    }

    #[test]
    fn normalize_datetime_unwraps_low_cardinality() {
        let mut r = ch_result(
            &[
                "LowCardinality(DateTime('UTC'))",
                "LowCardinality(Nullable(DateTime('UTC')))",
            ],
            vec![vec![json!("2026-09-11T22:38:08Z"), J::Null]],
        );
        normalize_datetime_columns(&mut r);
        assert_eq!(r.rows[0], [json!("2026-09-11T22:38:08+00:00"), J::Null]);
    }

    #[test]
    fn normalize_cold_rewrites_empty_selector_to_null() {
        let mut r = ch_result(
            &["String", "String"],
            vec![
                vec![json!(""), json!("")],
                vec![json!("0xddf252ad"), json!("keep")],
            ],
        );
        // Only column 0 is a projected `logs.selector`.
        normalize_cold_result(&mut r, &[0]);
        assert_eq!(r.rows[0][0], J::Null);
        assert_eq!(r.rows[0][1], json!("")); // non-selector '' kept
        assert_eq!(r.rows[1][0], json!("0xddf252ad"));
        assert_eq!(r.rows[1][1], json!("keep"));
    }

    // ========================================================================
    // Tiered hot-engine choice
    // ========================================================================

    #[test]
    fn hot_split_retries_only_postgres_availability_failures() {
        let unavailable = anyhow::Error::new(PostgresQueryFailure::Unavailable {
            message: "connection closed".to_string(),
        });
        assert!(is_retryable_hot_postgres_failure(&unavailable));

        for code in [
            SqlState::UNDEFINED_TABLE,
            SqlState::CONNECTION_FAILURE,
            SqlState::ADMIN_SHUTDOWN,
            SqlState::CRASH_SHUTDOWN,
            SqlState::CANNOT_CONNECT_NOW,
            SqlState::DATABASE_DROPPED,
        ] {
            let database = anyhow::Error::new(PostgresQueryFailure::Database {
                code,
                message: "availability error".to_string(),
            });
            assert!(is_retryable_hot_postgres_failure(&database));
        }

        for code in [
            SqlState::from_code("22021"),
            SqlState::QUERY_CANCELED,
            SqlState::SYNTAX_ERROR,
        ] {
            let database = anyhow::Error::new(PostgresQueryFailure::Database {
                code,
                message: "query error".to_string(),
            });
            assert!(!is_retryable_hot_postgres_failure(&database));
        }

        let timeout = anyhow::Error::new(PostgresQueryFailure::Timeout);
        assert!(!is_retryable_hot_postgres_failure(&timeout));

        let processing = anyhow::Error::new(PostgresQueryFailure::Processing {
            message: "result limit".to_string(),
        });
        assert!(!is_retryable_hot_postgres_failure(&processing));
        assert!(!is_retryable_hot_postgres_failure(&anyhow!(
            "validation error"
        )));
    }

    #[test]
    fn hot_aggregates_prefer_clickhouse_by_span() {
        use crate::query::HotWindow;
        let tip = 29_218_717;
        let wide = HotWindow {
            floor: Some(tip - TIERED_HOT_AGG_CH_MIN_SPAN),
            aggregate: true,
        };
        assert!(hot_query_prefers_clickhouse(&wide, tip));
        // Narrow aggregate (page-enrichment IN-list): stays on PostgreSQL.
        let narrow = HotWindow {
            floor: Some(tip - 100),
            aggregate: true,
        };
        assert!(!hot_query_prefers_clickhouse(&narrow, tip));
        // Unprovable span (timestamp bound): treated as wide.
        let unknown = HotWindow {
            floor: None,
            aggregate: true,
        };
        assert!(hot_query_prefers_clickhouse(&unknown, tip));
        // Non-aggregates always stay on PostgreSQL.
        let page = HotWindow {
            floor: None,
            aggregate: false,
        };
        assert!(!hot_query_prefers_clickhouse(&page, tip));
    }

    // ========================================================================
    // Event CTE SQL Generation Tests (Both Engines)
    // ========================================================================

    #[test]
    fn test_transfer_cte_postgres() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();
        assert_snapshot!(sig.to_cte_sql_postgres());
    }

    #[test]
    fn test_transfer_cte_clickhouse() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();
        assert_snapshot!(sig.to_cte_sql_clickhouse());
    }

    #[test]
    fn test_transfer_cte_tiered() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();
        assert_snapshot!(sig.to_cte_sql_tiered());
    }

    #[test]
    fn test_apply_ctes_tiered_pushdown() {
        let sql = "SELECT \"from\", \"to\", value FROM Transfer WHERE address = '0x20c54c5f742f123abb49a982ffe9ba3d82fd8a86' AND block_num > 100";
        let sigs = ["Transfer(address indexed from, address indexed to, uint256 value)"];
        assert_snapshot!(apply_event_signature_ctes_tiered(sql, &sigs).unwrap());
    }

    #[test]
    fn test_approval_cte_postgres() {
        let sig = EventSignature::parse(
            "Approval(address indexed owner, address indexed spender, uint256 value)",
        )
        .unwrap();
        assert_snapshot!(sig.to_cte_sql_postgres());
    }

    #[test]
    fn test_approval_cte_clickhouse() {
        let sig = EventSignature::parse(
            "Approval(address indexed owner, address indexed spender, uint256 value)",
        )
        .unwrap();
        assert_snapshot!(sig.to_cte_sql_clickhouse());
    }

    #[test]
    fn test_swap_cte_postgres() {
        let sig = EventSignature::parse(
            "Swap(address indexed sender, uint256 amount0In, uint256 amount1In, uint256 amount0Out, uint256 amount1Out, address indexed to)"
        ).unwrap();
        assert_snapshot!(sig.to_cte_sql_postgres());
    }

    #[test]
    fn test_swap_cte_clickhouse() {
        let sig = EventSignature::parse(
            "Swap(address indexed sender, uint256 amount0In, uint256 amount1In, uint256 amount0Out, uint256 amount1Out, address indexed to)"
        ).unwrap();
        assert_snapshot!(sig.to_cte_sql_clickhouse());
    }

    #[test]
    fn test_paused_cte_postgres() {
        let sig = EventSignature::parse("Paused(bool paused)").unwrap();
        assert_snapshot!(sig.to_cte_sql_postgres());
    }

    #[test]
    fn test_paused_cte_clickhouse() {
        let sig = EventSignature::parse("Paused(bool paused)").unwrap();
        assert_snapshot!(sig.to_cte_sql_clickhouse());
    }

    #[test]
    fn test_role_granted_cte_postgres() {
        let sig = EventSignature::parse(
            "RoleGranted(bytes32 indexed role, address indexed account, address indexed sender)",
        )
        .unwrap();
        assert_snapshot!(sig.to_cte_sql_postgres());
    }

    #[test]
    fn test_role_granted_cte_clickhouse() {
        let sig = EventSignature::parse(
            "RoleGranted(bytes32 indexed role, address indexed account, address indexed sender)",
        )
        .unwrap();
        assert_snapshot!(sig.to_cte_sql_clickhouse());
    }

    #[test]
    fn test_filtered_cte_postgres() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();
        let mut used_columns = std::collections::HashSet::new();
        used_columns.insert("to".to_string());
        used_columns.insert("value".to_string());
        assert_snapshot!(sig.to_cte_sql_postgres_filtered(Some(&used_columns)));
    }

    #[test]
    fn test_filtered_cte_clickhouse() {
        let sig = EventSignature::parse(
            "Transfer(address indexed from, address indexed to, uint256 value)",
        )
        .unwrap();
        let mut used_columns = std::collections::HashSet::new();
        used_columns.insert("to".to_string());
        used_columns.insert("value".to_string());
        assert_snapshot!(sig.to_cte_sql_clickhouse_filtered(Some(&used_columns)));
    }

    // ========================================================================
    // Query Options Tests
    // ========================================================================

    #[test]
    fn test_query_options_default() {
        let options = QueryOptions::default();
        assert_eq!(options.timeout_ms, 5000);
        assert_eq!(options.limit, 10000);
    }

    #[test]
    fn test_postgres_query_validates_the_rewritten_sql() {
        let options = QueryOptions::default();
        let hash = format!("'0x{}'", "ab".repeat(32));
        let query = PostgresQuery::new(
            &format!("SELECT num FROM blocks WHERE hash = {hash}"),
            &[],
            &options,
        )
        .unwrap();
        assert!(query.sql().contains("'\\xabab"), "{}", query.sql());
        assert!(query.sql().ends_with("\nLIMIT 10000"), "{}", query.sql());
        assert!(PostgresQuery::new("SELECT num FROM blocks -- c", &[], &options).is_err());

        // The caller's limit may exceed the cap on limits users write.
        let options = QueryOptions {
            limit: HARD_LIMIT_MAX * 5,
            ..QueryOptions::default()
        };
        let query = PostgresQuery::new("SELECT num FROM blocks", &[], &options).unwrap();
        assert!(
            query.sql().ends_with(
                "
LIMIT 50000"
            ),
            "{}",
            query.sql()
        );
    }

    #[test]
    fn test_append_limit_uses_newline_after_line_comment() {
        let sql = "SELECT * FROM blocks -- trailing comment";
        let limited = append_limit_if_missing(sql, 100);
        assert_eq!(
            limited,
            "SELECT * FROM blocks -- trailing comment\nLIMIT 100"
        );
    }

    #[test]
    fn test_append_limit_preserves_existing_limit() {
        let sql = "SELECT * FROM blocks LIMIT 10";
        assert_eq!(append_limit_if_missing(sql, 100), sql);
    }

    #[test]
    fn nested_json_consumes_one_node_per_value() {
        let raw = format!(
            r#"{}"{}"{}"#,
            "[".repeat(48),
            "x".repeat(500_000),
            "]".repeat(48)
        );
        let mut budget = 49;
        let parsed = decode_pg_json(&raw, &mut budget).unwrap();
        assert_eq!(budget, 0);
        assert_eq!(serde_json::to_string(&parsed).unwrap(), raw);
        assert!(decode_pg_json(&format!("[{raw}]"), &mut 100).is_err());
        assert!(decode_pg_json("true false", &mut 100).is_err());
    }

    #[test]
    fn postgres_json_preserves_keys_and_numbers_and_bounds_nodes() {
        let mut budget = 32;
        let parsed=decode_pg_json(r#"{"$serde_json::private::RawValue":"42","n":123456789012345678901234567890,"huge":1e500,"array":[1,null]}"#,&mut budget).unwrap();
        assert_eq!(parsed["$serde_json::private::RawValue"], "42");
        assert_eq!(parsed["n"], "123456789012345678901234567890");
        assert_eq!(parsed["huge"], "1e500");
        assert_eq!(parsed["array"][0], 1);
        assert!(decode_pg_json("[0,0,0]", &mut 2).is_err());
    }

    #[test]
    fn test_estimated_json_value_bytes_counts_nested_strings() {
        let value = serde_json::json!({
            "rows": [["abc"], ["defg"]],
            "ok": true
        });

        assert_eq!(
            estimated_json_value_bytes(&value),
            serde_json::to_vec(&value).unwrap().len()
        );
    }

    #[test]
    fn test_estimated_json_value_bytes_counts_escapes_and_quotes() {
        for s in [
            String::new(),
            "\"".repeat(1024),
            "\u{1}".repeat(1024),
            "a\\b\n\t\"\u{1f}\u{7f}".repeat(100),
            "h\u{e9}llo \u{1f600}".repeat(100),
        ] {
            let value = J::String(s);
            assert_eq!(
                estimated_json_value_bytes(&value),
                serde_json::to_vec(&value).unwrap().len()
            );
        }

        // Quotes double and control characters take six bytes, plus the quotes.
        assert_eq!(estimated_json_value_bytes(&json!("\"".repeat(1024))), 2050);
        assert_eq!(
            estimated_json_value_bytes(&json!("\u{1}".repeat(1024))),
            6146
        );
    }

    #[test]
    fn test_row_result_bytes_charges_empty_cells() {
        let values = vec![json!(""); 512];
        let row = row_result_bytes(&values);

        // 512 times `""`, 511 commas, the brackets and the comma after the row.
        assert_eq!(row, 512 * 2 + 511 + 2 + 1);
        assert_eq!(row, serde_json::to_vec(&values).unwrap().len() + 1);
        // 10,000 such rows far exceed the budget they used to stay under.
        assert!(row * 10_000 > MAX_QUERY_RESULT_BYTES);
    }

    #[test]
    fn test_row_result_bytes_matches_serialized_row() {
        let values = vec![
            json!("\"quoted\" \u{1}"),
            json!(null),
            json!(-42),
            json!(true),
            json!("0xdeadbeef"),
        ];
        assert_eq!(
            row_result_bytes(&values),
            serde_json::to_vec(&values).unwrap().len() + 1
        );
        assert_eq!(row_result_bytes(&[]), 3);
    }

    #[test]
    fn test_row_result_bytes_charges_null_cells_only_their_json_size() {
        // A `jsonb` column formats as null (4 bytes) however large its wire
        // length, so it costs the response budget only `null`.
        let values = vec![J::Null, json!("a")];
        assert_eq!(row_result_bytes(&values), 4 + 3 + 1 + 2 + 1);

        // Its wire length counts against the larger wire budget instead: 10,000
        // such rows stay under the response budget but not under the wire one.
        assert!(row_result_bytes(&values) * 10_000 < MAX_QUERY_RESULT_BYTES);
        let mut wire = 0;
        let mut rows = 0;
        while let Ok(total) = add_wire_bytes(wire, 500_000) {
            wire = total;
            rows += 1;
        }
        assert!(rows < 10_000);
        assert!(wire > MAX_QUERY_RESULT_BYTES);
        assert_eq!(
            add_wire_bytes(wire, MAX_QUERY_WIRE_BYTES)
                .unwrap_err()
                .to_string(),
            "Query read more than 41943040 bytes from the database"
        );
        assert_eq!(
            add_wire_bytes(0, MAX_QUERY_WIRE_BYTES).unwrap(),
            MAX_QUERY_WIRE_BYTES
        );
    }

    #[test]
    fn test_raw_cell_reads_wire_length_of_any_type() {
        for ty in [
            Type::INT4_ARRAY,
            Type::TEXT_ARRAY,
            Type::JSONB,
            Type::UUID,
            Type::INT8,
            Type::TEXT,
        ] {
            assert!(RawCell::accepts(&ty), "{ty}");
            let RawCell(len) = RawCell::from_sql_nullable(&ty, Some(&[0; 4096])).unwrap();
            assert_eq!(len, 4096, "{ty}");
            let RawCell(len) = RawCell::from_sql_nullable(&ty, None).unwrap();
            assert_eq!(len, 0, "{ty}");
        }
    }

    #[test]
    fn test_check_cell_len_boundary() {
        assert_eq!(check_cell_len(MAX_CELL_BYTES).unwrap(), MAX_CELL_BYTES);
        assert_eq!(
            check_cell_len(MAX_CELL_BYTES + 1).unwrap_err().to_string(),
            "Query result cell exceeded 1048576 bytes"
        );
    }

    #[test]
    fn test_add_result_cells_boundary() {
        assert_eq!(add_result_cells(0, 512).unwrap(), 512);
        assert_eq!(
            add_result_cells(MAX_QUERY_CELLS - 512, 512).unwrap(),
            MAX_QUERY_CELLS
        );
        assert_eq!(
            add_result_cells(MAX_QUERY_CELLS - 511, 512)
                .unwrap_err()
                .to_string(),
            "Query result exceeded 1000000 cells"
        );
        assert!(add_result_cells(usize::MAX, 1).is_err());
    }

    #[test]
    fn test_bound_row_size_wraps_the_query() {
        assert_eq!(
            bound_row_size("SELECT num FROM blocks ORDER BY num LIMIT 5").unwrap(),
            "SELECT * FROM (\n\
             SELECT num FROM blocks ORDER BY num LIMIT 5\n\
             ) AS tidx_bounded_row\n\
             WHERE CASE WHEN octet_length((tidx_bounded_row.*)::text) <= 10485760 THEN true\n\
             ELSE ('tidx_row_too_large ' || octet_length((tidx_bounded_row.*)::text))::boolean END"
        );
    }

    #[test]
    fn test_bound_row_size_cuts_statement_delimiters() {
        let inner = |sql: &str| {
            let wrapped = bound_row_size(sql).unwrap();
            let body = wrapped.strip_prefix("SELECT * FROM (\n").unwrap();
            body.split_once("\n) AS tidx_bounded_row")
                .unwrap()
                .0
                .to_string()
        };

        assert_eq!(inner("SELECT 1 LIMIT 5;"), "SELECT 1 LIMIT 5");
        assert_eq!(inner(" ; SELECT 1 LIMIT 5 ;; "), "SELECT 1 LIMIT 5");
        // Comments after the last token go with the delimiter; inner ones stay.
        assert_eq!(inner("SELECT 1 -- a\n; -- b"), "SELECT 1");
        assert_eq!(inner("SELECT 1 -- a\n, 2;"), "SELECT 1 -- a\n, 2");
        assert_eq!(inner("SELECT ';' ; "), "SELECT ';'");
        // Offsets count characters of a line, not bytes, and lines from the top.
        assert_eq!(
            inner("; SELECT '\u{e9}\u{e9}'\n, 2\n;"),
            "SELECT '\u{e9}\u{e9}'\n, 2"
        );
        // Without delimiters the text, comments included, is kept as it is.
        assert_eq!(inner("-- top\nSELECT 1 -- end"), "-- top\nSELECT 1 -- end");

        assert_eq!(
            bound_row_size(" ; ;").unwrap_err().to_string(),
            "Empty query"
        );
    }

    #[test]
    fn test_row_too_large_is_the_bounded_row_error_only() {
        let message =
            format!("invalid input syntax for type boolean: \"{ROW_TOO_LARGE_MARKER} 6400002\"");
        assert!(is_row_too_large(
            &SqlState::INVALID_TEXT_REPRESENTATION,
            &message
        ));
        // Other casts to boolean, and other errors that show the marker, are not it.
        assert!(!is_row_too_large(
            &SqlState::INVALID_TEXT_REPRESENTATION,
            "invalid input syntax for type boolean: \"maybe\""
        ));
        assert!(!is_row_too_large(&SqlState::SYNTAX_ERROR, &message));

        assert_eq!(
            row_too_large().to_string(),
            "Query result row exceeded 10485760 bytes"
        );
        let classified = classify_query_execution_error(row_too_large());
        assert_eq!(
            classified.to_string(),
            "Query error: Query result row exceeded 10485760 bytes"
        );
        assert!(!is_retryable_hot_postgres_failure(&classified));
    }

    #[test]
    fn test_estimated_json_value_bytes_numbers_match_json_text() {
        for n in [
            json!(0),
            json!(-42),
            json!(u64::MAX),
            json!(i64::MIN),
            json!(1.5),
            json!(1e-7),
        ] {
            assert_eq!(estimated_json_value_bytes(&n), n.to_string().len(), "{n}");
        }
    }

    // ========================================================================
    // Sanitize Error Tests
    // ========================================================================

    #[test]
    fn test_sanitize_removes_file_paths() {
        let error = "Error at /home/user/project/src/main.rs:42";
        let sanitized = sanitize_db_error(error);
        assert!(!sanitized.contains("/home/user"));
        assert!(sanitized.contains("[path]"));
    }

    #[test]
    fn test_sanitize_removes_connection_strings() {
        // Note: the path regex runs first, so parts of the URL may be matched as paths
        // The key is that sensitive info (user:pass) is removed
        let error = "Connection failed: postgres://user:pass@host:5432/db";
        let sanitized = sanitize_db_error(error);
        // User credentials should not be visible
        assert!(!sanitized.contains("user:pass"));
        // Either [connection] or [path] replacement happened
        assert!(sanitized.contains("[connection]") || sanitized.contains("[path]"));
    }

    #[test]
    fn test_sanitize_removes_ip_addresses() {
        let error = "Connection to 192.168.1.100:5432 failed";
        let sanitized = sanitize_db_error(error);
        assert!(!sanitized.contains("192.168.1.100"));
        assert!(sanitized.contains("[address]"));
    }

    #[test]
    fn test_sanitize_truncates_long_errors() {
        let error = "x".repeat(600);
        let sanitized = sanitize_db_error(&error);
        assert!(sanitized.len() < 510); // 500 + "..."
        assert!(sanitized.ends_with("..."));
    }

    #[test]
    fn test_sanitize_truncates_multibyte_on_char_boundary() {
        // 3-byte chars; byte 500 falls mid-character.
        let error = "語".repeat(400);
        let sanitized = sanitize_db_error(&error);
        assert!(sanitized.ends_with("..."));
        assert!(sanitized.trim_end_matches("...").chars().all(|c| c == '語'));
    }
}
