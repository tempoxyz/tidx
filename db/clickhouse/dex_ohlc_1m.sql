-- 1-minute OHLC (candlestick) buckets per trading pair, refreshed on a schedule.
--
-- The OHLC endpoint currently scans up to ~1000 raw `OrderFilled` rows per
-- request, decodes them from `logs`, joins each to its `OrderPlaced`, and
-- buckets in memory — which caps long windows (`truncated: true`) and repeats
-- the join+decode on every call.
--
-- This refreshable materialized view pre-buckets the decoded fills, each joined
-- to its order's state at the fill, into 1-minute candles and stores them in
-- its own MergeTree ordered by `(token, bucket)`, so a chart read is a
-- primary-key range scan over candles instead of raw fills. Coarser intervals
-- (5m, 1h, …) re-bucket these 1m candles client-side: high = max(high),
-- low = min(low), open = first bucket's open, close = last bucket's close,
-- volumes summed.
--
-- The order's state at the fill is not always its placement. A fully filled
-- flip order is flipped in place: it keeps its `orderId`, its side inverts,
-- its tick becomes the old flip tick, and the DEX emits `OrderFlipped` instead
-- of a new `OrderPlaced`, again on every later full fill. A join on `orderId`
-- alone against `dex_orders` would price every fill after a flip with the
-- placement's side and tick. Each fill is therefore ASOF-joined to the latest
-- `dex_order_events` row (placement or flip) of its order strictly before the
-- fill's `(block_num, log_idx)`. The fill that triggers a flip is logged
-- before its `OrderFlipped`, so it keeps the pre-flip price.
--
-- An ASOF join matches on a single inequality column, so `pos` packs the
-- position into one UInt128 as `block_num * 2^32 + log_idx`. `log_idx` is a
-- non-negative Int32, so below 2^32, and a non-negative Int64 block number
-- times 2^32 stays below 2^95, so `pos` orders exactly like
-- `(block_num, log_idx)` with no bound on the chain's height.
--
-- `dex_fills` and `dex_order_events` are `ReplacingMergeTree`s, and a replayed
-- block range leaves duplicate rows until their parts merge. Both are read with
-- `FINAL`, or `sum()` and `count()` would count a duplicated fill twice.
--
-- Why refreshable (full recompute) rather than an insert-time
-- AggregatingMergeTree: candles are keyed by `(token, bucket)` with no
-- `block_num`, so block-scoped reorg cleanup can't prune them and an
-- incremental aggregate would double-count reorged fills. A refreshable MV
-- recomputes and atomically swaps, so it is reorg-correct by construction —
-- the same reasoning as `token_balances_snapshot`.
--
-- Table size and refresh memory are bounded by the rolling retention window
-- below: the join only builds on the state of orders that were filled inside
-- it, not on every order ever placed or flipped. Long historical OHLC ranges
-- fall back to scanning `dex_fills` directly. Tune `REFRESH EVERY`, the
-- retention window, and the memory and spill settings to the deployment's fill
-- volume.
--
-- Price math mirrors the API exactly: the DEX prices `1 base =
-- (priceScale + tick) / priceScale quote` with `priceScale = 100000`. The
-- per-fill rate is `(priceScale + tick) / priceScale` for bids and its inverse
-- for asks; the quote amount is `intDiv(amountFilled * (priceScale + tick),
-- priceScale)`.
--
-- Requires `allow_experimental_refreshable_materialized_view` at creation time;
-- the sink sets it when applying this DDL.
CREATE MATERIALIZED VIEW IF NOT EXISTS dex_ohlc_1m
REFRESH EVERY 1 MINUTE
ENGINE = MergeTree
PARTITION BY toYYYYMM(bucket)
ORDER BY (token, bucket)
SETTINGS default_compression_codec = 'ZSTD(1)'
AS
SELECT
    toStartOfInterval(block_timestamp, INTERVAL 1 MINUTE) AS bucket,
    token,
    argMin(rate, (block_num, log_idx)) AS open,
    max(rate) AS high,
    min(rate) AS low,
    argMax(rate, (block_num, log_idx)) AS close,
    sum(amountFilled) AS base_volume,
    sum(quote_amount) AS quote_volume,
    count() AS fill_count
FROM
(
    SELECT
        f.block_num AS block_num,
        f.log_idx AS log_idx,
        f.block_timestamp AS block_timestamp,
        e.token AS token,
        f.amountFilled AS amountFilled,
        intDiv(f.amountFilled * toUInt256(toInt64(100000) + e.tick), 100000) AS quote_amount,
        if(
            e.isBid = 1,
            (toFloat64(100000) + e.tick) / 100000,
            toFloat64(100000) / (toFloat64(100000) + e.tick)
        ) AS rate
    FROM
    (
        SELECT
            block_num,
            log_idx,
            block_timestamp,
            orderId,
            amountFilled,
            toUInt128(block_num) * 4294967296 + toUInt128(log_idx) AS pos
        FROM dex_fills FINAL
        WHERE block_timestamp >= now() - INTERVAL 30 DAY
    ) AS f
    ASOF INNER JOIN
    (
        -- The join loads its right side into memory, so it only holds state
        -- for orders with a fill in the window: their events inside the
        -- window, plus each one's latest earlier event, which carries its
        -- state into the window (a placement or a flip may be months old).
        -- Block timestamps never decrease with block number, so every event
        -- before the split precedes every event after it. The split and the
        -- order lookback are a day wider than the fill window so that every
        -- windowed fill still finds its state if the `now()` calls differ.
        SELECT
            orderId,
            token,
            isBid,
            tick,
            toUInt128(block_num) * 4294967296 + toUInt128(log_idx) AS pos
        FROM dex_order_events FINAL
        WHERE orderId IN
        (
            SELECT orderId
            FROM dex_fills
            WHERE block_timestamp >= now() - INTERVAL 31 DAY
        )
        AND block_timestamp >= now() - INTERVAL 31 DAY
        UNION ALL
        SELECT
            orderId,
            argMax(token, (block_num, log_idx)),
            argMax(isBid, (block_num, log_idx)),
            argMax(tick, (block_num, log_idx)),
            max(toUInt128(block_num) * 4294967296 + toUInt128(log_idx))
        FROM dex_order_events FINAL
        WHERE orderId IN
        (
            SELECT orderId
            FROM dex_fills
            WHERE block_timestamp >= now() - INTERVAL 31 DAY
        )
        AND block_timestamp < now() - INTERVAL 31 DAY
        GROUP BY orderId
    ) AS e ON f.orderId = e.orderId AND f.pos > e.pos
)
GROUP BY token, bucket
SETTINGS
    max_threads = 4,
    max_memory_usage = 8589934592,
    max_bytes_before_external_group_by = 2000000000
