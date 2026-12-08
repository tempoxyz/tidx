//! Weekly range partitioning for the core PG tables.
//!
//! Fresh installs create `blocks`/`txs`/`logs`/`receipts` as partitioned
//! tables (see `db/*.sql`). Legacy deployments keep plain tables; every
//! entry point here no-ops when the tables are not partitioned.
//!
//! Partitions live on a fixed epoch-aligned weekly grid so all writers
//! agree on boundaries without coordination.

use anyhow::Result;
use chrono::{DateTime, TimeZone, Utc};
use std::sync::Arc;
use tokio::sync::{Mutex, OnceCell};

use super::Pool;

/// Tables partitioned by their block-timestamp column on fresh installs.
const PARTITIONED_TABLES: &[&str] = &["blocks", "txs", "logs", "receipts"];

const WEEK_SECS: i64 = 7 * 24 * 60 * 60;

/// Week index on the epoch-aligned grid for a timestamp.
pub fn week_index(ts: DateTime<Utc>) -> i64 {
    ts.timestamp().div_euclid(WEEK_SECS)
}

/// Start of an epoch-grid week.
pub fn week_start(week: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(week * WEEK_SECS, 0).unwrap()
}

/// Partition name for a table + week, e.g. `blocks_p20260702`.
pub fn partition_name(table: &str, week: i64) -> String {
    format!("{table}_p{}", week_start(week).format("%Y%m%d"))
}

/// Whether the core tables are natively partitioned (fresh installs).
pub async fn is_partitioned(pool: &Pool) -> Result<bool> {
    let conn = pool.get().await?;
    let row = conn
        .query_opt(
            "SELECT relkind = 'p' FROM pg_class
             WHERE relname = 'blocks' AND relnamespace = 'public'::regnamespace",
            &[],
        )
        .await?;
    Ok(row.map(|r| r.get::<_, bool>(0)).unwrap_or(false))
}

/// Create weekly partitions covering `[min_ts, max_ts]` for all core tables.
/// Idempotent. No-op on legacy (non-partitioned) deployments.
pub async fn ensure_partitions_covering(
    pool: &Pool,
    min_ts: DateTime<Utc>,
    max_ts: DateTime<Utc>,
) -> Result<()> {
    if !is_partitioned(pool).await? {
        return Ok(());
    }
    create_weeks(pool, week_index(min_ts), week_index(max_ts)).await
}

/// List attached weekly partitions of a table as `(name, week_start)`,
/// ordered oldest first. Parses bounds from the epoch-grid naming scheme.
pub async fn list_partitions(pool: &Pool, table: &str) -> Result<Vec<(String, DateTime<Utc>)>> {
    let conn = pool.get().await?;
    let rows = conn
        .query(
            "SELECT c.relname FROM pg_inherits i
             JOIN pg_class c ON c.oid = i.inhrelid
             JOIN pg_class p ON p.oid = i.inhparent
             WHERE p.relname = $1 AND p.relnamespace = 'public'::regnamespace
             ORDER BY c.relname",
            &[&table],
        )
        .await?;

    let prefix = format!("{table}_p");
    let mut out = Vec::new();
    for row in rows {
        let name: String = row.get(0);
        let Some(date) = name.strip_prefix(&prefix) else {
            continue;
        };
        let Ok(date) = chrono::NaiveDate::parse_from_str(date, "%Y%m%d") else {
            continue;
        };
        let start = Utc.from_utc_datetime(&date.and_hms_opt(0, 0, 0).unwrap());
        out.push((name, start));
    }
    Ok(out)
}

/// Detach + drop a single partition. Detach uses CONCURRENTLY so readers
/// and writers on other partitions are never blocked.
pub async fn drop_partition(pool: &Pool, table: &str, name: &str) -> Result<()> {
    let conn = pool.get().await?;
    // DETACH CONCURRENTLY cannot run inside a transaction block.
    let detach = conn
        .execute(
            &format!("ALTER TABLE {table} DETACH PARTITION {name} CONCURRENTLY"),
            &[],
        )
        .await;
    if detach.is_err() {
        // A cancelled prior detach leaves the partition pending; FINALIZE completes it.
        conn.execute(
            &format!("ALTER TABLE {table} DETACH PARTITION {name} FINALIZE"),
            &[],
        )
        .await?;
    }
    conn.execute(&format!("DROP TABLE IF EXISTS {name}"), &[])
        .await?;
    Ok(())
}

/// Settle tables on the weekly naming grid of the core tables that are no
/// longer attached to their parent, as `drop_partition` leaves behind when it
/// stops between its DETACH and its DROP. Returns the dropped names.
///
/// A table in a week the prune round drops (its whole week is before the
/// cutoff) is dropped: its rows were already out of the queried tables while
/// detached, and the archive serves its heights once the prune line passes
/// them. A table in a week of the hot window may hold rows reorg cleanup
/// could not reach, since it deletes through the parent tables: it is
/// dropped together with the week's rows above the prune line in every table,
/// with writes to that week held off, so the week reads as a gap that the hot
/// window's hydration refills across all four tables. A table that fails is
/// logged and skipped so one bad leftover cannot stall retention.
pub async fn drop_detached_partitions(
    pool: &Pool,
    cutoff: DateTime<Utc>,
    pruned_below: u64,
) -> Result<Vec<String>> {
    let conn = pool.get().await?;
    let rows = conn
        .query(
            "SELECT c.relname FROM pg_class c
             WHERE c.relkind = 'r'
               AND c.relnamespace = 'public'::regnamespace
               AND c.relname ~ '^(blocks|txs|logs|receipts)_p[0-9]{8}$'
               AND NOT EXISTS (SELECT 1 FROM pg_inherits i WHERE i.inhrelid = c.oid)
             ORDER BY c.relname",
            &[],
        )
        .await?;
    let mut dropped = Vec::with_capacity(rows.len());
    for row in rows {
        let name: String = row.get(0);
        let Some((table, date)) = name.split_once("_p") else {
            continue;
        };
        let Ok(date) = chrono::NaiveDate::parse_from_str(date, "%Y%m%d") else {
            continue;
        };
        let start = Utc.from_utc_datetime(&date.and_hms_opt(0, 0, 0).unwrap());
        let week = week_index(start);
        // Off the grid: not a name `create_weeks` produces.
        if week_start(week) != start {
            continue;
        }
        let result = async {
            if week_start(week + 1) <= cutoff {
                conn.execute(&format!("DROP TABLE IF EXISTS public.\"{name}\""), &[])
                    .await?;
                return Ok::<_, anyhow::Error>(true);
            }
            let from = start.format("%Y-%m-%d %H:%M:%S+00");
            let to = week_start(week + 1).format("%Y-%m-%d %H:%M:%S+00");
            // A week of deletes can outlast the pool's statement timeout, but
            // waiting long on a lock would hold up the week's writes instead.
            conn.batch_execute(
                "BEGIN;\nSET LOCAL statement_timeout = 0;\nSET LOCAL lock_timeout = '5s';",
            )
            .await?;
            let settled = async {
                // Lock the leftover, then check it is still the detached table
                // seen above: an earlier sweep may have dropped it and the
                // week been refilled under a new table of the same name.
                let locked = conn
                    .batch_execute(&format!(
                        "LOCK TABLE public.\"{name}\" IN ACCESS EXCLUSIVE MODE"
                    ))
                    .await;
                if let Err(e) = locked {
                    if e.code() == Some(&tokio_postgres::error::SqlState::UNDEFINED_TABLE) {
                        return Ok(false);
                    }
                    return Err(e.into());
                }
                let detached: bool = conn
                    .query_one(
                        "SELECT NOT EXISTS (SELECT 1 FROM pg_inherits
                         WHERE inhrelid = to_regclass(format('public.%I', $1::TEXT)))",
                        &[&name],
                    )
                    .await?
                    .get(0);
                if !detached {
                    return Ok(false);
                }
                // The week's attached partitions in the other tables, locked
                // against writes so a block written meanwhile can't lose its
                // rows in some tables but not others.
                let siblings: Vec<String> = PARTITIONED_TABLES
                    .iter()
                    .filter(|parent| **parent != table)
                    .map(|parent| partition_name(parent, week))
                    .collect();
                let attached: Vec<String> = conn
                    .query(
                        "SELECT c.relname::TEXT FROM pg_class c
                         JOIN pg_inherits i ON i.inhrelid = c.oid
                         WHERE c.relnamespace = 'public'::regnamespace AND c.relname = ANY($1)
                         ORDER BY c.relname",
                        &[&siblings],
                    )
                    .await?
                    .iter()
                    .map(|row| row.get(0))
                    .collect();
                let mut sql = String::new();
                if !attached.is_empty() {
                    let list: Vec<String> = attached
                        .iter()
                        .map(|n| format!("public.\"{n}\""))
                        .collect();
                    sql.push_str(&format!(
                        "LOCK TABLE {} IN SHARE ROW EXCLUSIVE MODE;\n",
                        list.join(", ")
                    ));
                }
                sql.push_str(&format!("DROP TABLE public.\"{name}\";\n"));
                for parent in PARTITIONED_TABLES {
                    let (ts_col, num_col) = if *parent == "blocks" {
                        ("timestamp", "num")
                    } else {
                        ("block_timestamp", "block_num")
                    };
                    sql.push_str(&format!(
                        "DELETE FROM public.{parent} WHERE {ts_col} >= '{from}' AND {ts_col} < '{to}' \
                         AND {num_col} > {pruned_below};\n"
                    ));
                }
                conn.batch_execute(&sql).await?;
                Ok::<_, anyhow::Error>(true)
            }
            .await;
            match settled {
                Ok(true) => conn.batch_execute("COMMIT").await?,
                Ok(false) => {
                    conn.batch_execute("ROLLBACK").await?;
                    return Ok(false);
                }
                Err(e) => {
                    let _ = conn.batch_execute("ROLLBACK").await;
                    return Err(e);
                }
            }
            tracing::info!(
                partition = %name,
                "Dropped a detached partition with unarchived rows; its week is left for hydration to refill"
            );
            Ok(true)
        }
        .await;
        match result {
            Ok(true) => dropped.push(name),
            Ok(false) => {}
            Err(e) => tracing::warn!(
                partition = %name,
                error = %e,
                "Failed to settle a detached partition; writes for its week fail until it is removed"
            ),
        }
    }
    Ok(dropped)
}

async fn create_weeks(pool: &Pool, w0: i64, w1: i64) -> Result<()> {
    if w1 < w0 {
        return Ok(());
    }
    let conn = pool.get().await?;
    // Advisory lock serializes concurrent partition DDL across processes.
    let mut sql =
        String::from("BEGIN;\nSELECT pg_advisory_xact_lock(hashtext('tidx_partitions'));\n");
    for week in w0..=w1 {
        let from = week_start(week).format("%Y-%m-%d %H:%M:%S+00");
        let to = week_start(week + 1).format("%Y-%m-%d %H:%M:%S+00");
        for table in PARTITIONED_TABLES {
            let name = partition_name(table, week);
            sql.push_str(&format!(
                "CREATE TABLE IF NOT EXISTS {name} PARTITION OF {table} FOR VALUES FROM ('{from}') TO ('{to}');\n"
            ));
        }
    }
    sql.push_str("COMMIT;");
    conn.batch_execute(&sql).await?;
    Ok(())
}

/// Per-process cache of which weekly partitions exist so the hot write
/// path skips catalog checks and DDL entirely once a week is covered.
#[derive(Clone, Default)]
pub struct PartitionCoverage {
    partitioned: Arc<OnceCell<bool>>,
    /// Hull of week indices known to have partitions.
    covered: Arc<Mutex<Option<(i64, i64)>>>,
}

impl PartitionCoverage {
    /// Ensure weekly partitions exist for every timestamp in `[min_ts, max_ts]`.
    /// No-op on legacy (non-partitioned) deployments.
    pub async fn ensure(
        &self,
        pool: &Pool,
        min_ts: DateTime<Utc>,
        max_ts: DateTime<Utc>,
    ) -> Result<()> {
        let partitioned = self
            .partitioned
            .get_or_try_init(|| is_partitioned(pool))
            .await?;
        if !*partitioned {
            return Ok(());
        }

        let (w0, w1) = (week_index(min_ts), week_index(max_ts));
        let mut covered = self.covered.lock().await;
        let (lo, hi) = match *covered {
            Some((lo, hi)) if w0 >= lo && w1 <= hi => return Ok(()),
            Some((lo, hi)) => (lo.min(w0), hi.max(w1)),
            None => (w0, w1),
        };
        create_weeks(pool, lo, hi).await?;
        *covered = Some((lo, hi));
        Ok(())
    }

    /// Forget cached coverage (used after partitions are dropped).
    pub async fn reset(&self) {
        *self.covered.lock().await = None;
    }
}
