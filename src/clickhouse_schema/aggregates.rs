//! Aggregate-only views: totals in fixed cells, each covering at least [`MIN_GROUP_SIZE`]
//! accounts, for servers whose readers may see totals but not any account's activity
//! (`[http] query_scope = "aggregate"`, see [`crate::query::scope`]).

use super::{ClickHouseObject, ClickHouseObjectKind};

/// The fewest distinct accounts a published cell may describe.
pub const MIN_GROUP_SIZE: u64 = 20;
/// The largest share of a cell one account may hold (sent volume, or balance): one half.
/// Withholds a cell that is mostly one account, including one padded with dust accounts to
/// reach [`MIN_GROUP_SIZE`].
pub const TOP1_MAX_SHARE: (u64, u64) = (1, 2);
/// The largest share the two largest accounts may hold together: three quarters. Stops either
/// of two big participants from reading off the other's amount.
pub const TOP2_MAX_SHARE: (u64, u64) = (3, 4);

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
    fn every_aggregate_withholds_dominated_cells() {
        // share <= n/d is written as top * d <= total * n, in integers.
        for object in OBJECTS {
            let ddl = object.ddl();
            let (n1, d1) = TOP1_MAX_SHARE;
            let (n2, d2) = TOP2_MAX_SHARE;
            assert_eq!((n1, d1), (1, 2));
            assert!(ddl.contains("* 2 <= "), "{}: top-1 rule", object.name);
            assert!(
                ddl.contains(&format!("* {d2} <= ")) && ddl.contains(&format!("* {n2}")),
                "{}: top-2 rule",
                object.name
            );
            assert!(
                ddl.contains("row_number() OVER (PARTITION BY"),
                "{}",
                object.name
            );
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
