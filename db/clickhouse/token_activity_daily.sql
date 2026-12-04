-- Daily token activity for readers who may see only totals.
--
-- One row per (day, token), published only when the cell is safe to show:
--   * at least 20 distinct accounts sent or received the token that day (the zero address,
--     used for mints and burns, is not counted), and
--   * no one or two senders dominate it: the largest sender moved at most half of the cell's
--     sent volume, and the two largest at most three quarters.
-- The minimum alone can be met by padding a cell with 19 dust accounts around one real one;
-- the dominance rule withholds that cell, because the real account still is most of it. It
-- also stops a participant who knows their own share from reading off the one other big one.
-- Because each row is a fixed cell, a query can only select and add whole cells: it cannot
-- narrow a cell to subtract one account out of it.
CREATE VIEW IF NOT EXISTS token_activity_daily AS
WITH
    cells AS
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
    ),
    senders AS
    (
        SELECT
            day,
            token,
            sent,
            row_number() OVER (PARTITION BY day, token ORDER BY sent DESC) AS rank
        FROM
        (
            SELECT toDate(block_timestamp) AS day, token, `from` AS sender, sum(amount) AS sent
            FROM token_transfers FINAL
            WHERE `from` != '0x0000000000000000000000000000000000000000'
            GROUP BY day, token, sender
        )
    ),
    dominance AS
    (
        SELECT
            day,
            token,
            sum(sent) AS total_sent,
            sumIf(sent, rank = 1) AS top1_sent,
            sumIf(sent, rank <= 2) AS top2_sent
        FROM senders
        GROUP BY day, token
    )
SELECT c.day AS day, c.token AS token, c.transfer_count AS transfer_count, c.volume AS volume,
       c.active_accounts AS active_accounts
FROM cells AS c
INNER JOIN dominance AS d ON c.day = d.day AND c.token = d.token
WHERE c.active_accounts >= 20
  AND d.top1_sent * 2 <= d.total_sent
  AND d.top2_sent * 4 <= d.total_sent * 3
