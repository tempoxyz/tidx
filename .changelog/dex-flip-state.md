---
tidx: patch
---

`dex_ohlc_1m` prices each fill at its order's state when the fill executed. A fully filled flip order flips in place, keeping its order id, and emits `OrderFlipped` instead of a new `OrderPlaced`, so candles used to price every later fill with the order's original side and tick. The new public `dex_order_events` table decodes both events into one row per order state, and the candles take the latest row before each fill. Candles also read their sources with `FINAL`, so fills duplicated by a replayed block range no longer inflate volumes and fill counts before parts merge. On upgrade, `dex_order_events` is filled from the indexed logs during schema setup, and candles are rebuilt by their next scheduled refresh.
