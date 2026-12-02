-- Current holder count and total balance per token, for readers who may see only totals.
--
-- Read from token_balances_snapshot (one positive-balance row per holder). A token with fewer
-- than 20 holders is withheld: its total would be a few holders' balances.
CREATE VIEW IF NOT EXISTS token_balance_totals AS
SELECT token, holder_count, total_balance
FROM
(
    SELECT token, count() AS holder_count, sum(balance) AS total_balance
    FROM token_balances_snapshot
    GROUP BY token
)
WHERE holder_count >= 20
