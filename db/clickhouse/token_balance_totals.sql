-- Current holder count and total balance per token, for readers who may see only totals.
--
-- Read from token_balances_snapshot (one positive-balance row per holder). A token is
-- withheld when it has fewer than 20 holders, or when one holder has more than half of its
-- supply held or the two largest more than three quarters: its total would then mostly be
-- those holders' balances.
CREATE VIEW IF NOT EXISTS token_balance_totals AS
SELECT token, holder_count, total_balance
FROM
(
    SELECT
        token,
        count() AS holder_count,
        sum(balance) AS total_balance,
        sumIf(balance, rank = 1) AS top1_balance,
        sumIf(balance, rank <= 2) AS top2_balance
    FROM
    (
        SELECT
            token,
            balance,
            row_number() OVER (PARTITION BY token ORDER BY balance DESC) AS rank
        FROM token_balances_snapshot
    )
    GROUP BY token
)
WHERE holder_count >= 20
  AND top1_balance * 2 <= total_balance
  AND top2_balance * 4 <= total_balance * 3
