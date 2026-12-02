//! Aggregate-only views: totals in fixed cells, each covering at least [`MIN_GROUP_SIZE`]
//! accounts, for servers whose readers may see totals but not any account's activity
//! (`[http] query_scope = "aggregate"`, see [`crate::query::scope`]).

use super::{ClickHouseObject, ClickHouseObjectKind};

/// The fewest distinct accounts a published cell may describe.
pub const MIN_GROUP_SIZE: u64 = 20;

const TOKEN_ACTIVITY_DAILY: &str = include_str!("../../db/clickhouse/token_activity_daily.sql");
const TOKEN_BALANCE_TOTALS: &str = include_str!("../../db/clickhouse/token_balance_totals.sql");

pub const OBJECTS: &[ClickHouseObject] = &[
    ClickHouseObject {
        name: "token_activity_daily",
        kind: ClickHouseObjectKind::View(TOKEN_ACTIVITY_DAILY),
        depends_on: &["token_transfers"],
        public_query: true,
        block_column: None,
        backfill: None,
    },
    ClickHouseObject {
        name: "token_balance_totals",
        kind: ClickHouseObjectKind::View(TOKEN_BALANCE_TOTALS),
        depends_on: &["token_balances_snapshot"],
        public_query: true,
        block_column: None,
        backfill: None,
    },
];

/// The objects an aggregate-scope server answers queries over.
pub fn names() -> impl Iterator<Item = &'static str> {
    OBJECTS.iter().map(|object| object.name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_aggregate_withholds_small_cells() {
        for object in OBJECTS {
            let ddl = object.ddl();
            assert!(
                ddl.contains(&format!(">= {MIN_GROUP_SIZE}")),
                "{} must withhold cells under {MIN_GROUP_SIZE} accounts",
                object.name
            );
            assert!(object.is_view());
        }
    }

    #[test]
    fn activity_does_not_count_the_zero_address_or_double_count_transfers() {
        let ddl = OBJECTS[0].ddl();
        assert!(ddl.contains("account != '0x0000000000000000000000000000000000000000'"));
        // Accounts are collected per cell without joining rows, so count() and sum() see each
        // transfer once.
        assert!(!ddl.contains("ARRAY JOIN"));
        assert!(ddl.contains("count() AS transfer_count"));
        assert!(ddl.contains("GROUP BY day, token"));
    }
}
