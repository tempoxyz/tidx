-- Daily token activity for readers who may see only totals.
--
-- One row per (day, token), and only when at least 20 distinct accounts sent or received that
-- token that day (the zero address, used for mints and burns, is not counted). A cell about a
-- handful of accounts would describe those accounts, so it is withheld rather than published.
-- Because each row is a fixed cell, a query can only select and add whole cells: it cannot
-- narrow a cell to subtract one account out of it.
CREATE VIEW IF NOT EXISTS token_activity_daily AS
SELECT day, token, transfer_count, volume, active_accounts
FROM
(
    SELECT
        toDate(block_timestamp) AS day,
        token,
        count() AS transfer_count,
        sum(amount) AS volume,
        length(arrayFilter(
            account -> account != '0x0000000000000000000000000000000000000000',
            arrayDistinct(arrayConcat(groupUniqArray(`from`), groupUniqArray(`to`)))
        )) AS active_accounts
    FROM token_transfers FINAL
    GROUP BY day, token
)
WHERE active_accounts >= 20
