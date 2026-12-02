//! What a server's query surface may read: everything public (`full`, the default) or only the
//! aggregate views (`aggregate`), for deployments whose readers may see totals but not any
//! account's rows.
//!
//! Set once at startup from `[http] query_scope`. In aggregate scope:
//! - `/query` with the ClickHouse engine accepts only [`crate::clickhouse_schema::aggregate_names`],
//!   alone or through CTEs over them;
//! - the PostgreSQL engine, whose tables are all row-level, refuses every query;
//! - `/views` is read-only.

use serde::{Deserialize, Serialize};
use std::sync::OnceLock;

/// `[http] query_scope`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum QueryScope {
    /// Every public table and view.
    #[default]
    Full,
    /// Only the aggregate views.
    Aggregate,
}

static SCOPE: OnceLock<QueryScope> = OnceLock::new();

/// Sets the process's scope. A second call with another scope is refused, so a server never
/// widens what it answers after it starts.
pub fn set(scope: QueryScope) -> anyhow::Result<()> {
    let current = *SCOPE.get_or_init(|| scope);
    anyhow::ensure!(current == scope, "query scope is already {current:?}");
    Ok(())
}

/// The process's scope (`full` until set).
pub fn current() -> QueryScope {
    SCOPE.get().copied().unwrap_or_default()
}

/// Whether `table` may be queried in `scope`.
pub fn table_allowed(table: &str, scope: QueryScope) -> bool {
    match scope {
        QueryScope::Full => crate::clickhouse_schema::is_public_query_table(table),
        QueryScope::Aggregate => {
            crate::clickhouse_schema::aggregate_names().any(|name| name == table)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn aggregate_scope_admits_only_aggregate_views() {
        for table in ["token_activity_daily", "token_balance_totals"] {
            assert!(table_allowed(table, QueryScope::Aggregate), "{table}");
            assert!(table_allowed(table, QueryScope::Full), "{table}");
        }
        for table in [
            "token_transfers",
            "token_balances",
            "token_balances_snapshot",
            "logs",
            "txs",
            "token_transfer_stats",
        ] {
            assert!(!table_allowed(table, QueryScope::Aggregate), "{table}");
        }
        assert!(table_allowed("token_transfers", QueryScope::Full));
    }

    #[test]
    fn parses_from_config() {
        #[derive(Deserialize)]
        struct Http {
            #[serde(default)]
            query_scope: QueryScope,
        }
        let http: Http = toml::from_str(r#"query_scope = "aggregate""#).unwrap();
        assert_eq!(http.query_scope, QueryScope::Aggregate);
        let http: Http = toml::from_str("").unwrap();
        assert_eq!(http.query_scope, QueryScope::Full);
    }
}
