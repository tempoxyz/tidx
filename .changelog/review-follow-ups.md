---
tidx: patch
---

Follow-ups to recent query, retention and streaming changes:

- The pruner settles leftover detached partitions safely: one whose week is past the retention cutoff with every row below the prune line is dropped as before; any other is dropped together with its week's rows above the prune line in every table, since a detached table misses reorg cleanup, so the week reads as a gap and hydration refills it from the chain. A failure settling one no longer stops the round's pruning.
- Live query streams count the initial chain-tip lookup against the stream's duration limit.
- Waits for a pooled connection share one deadline per request, so retries and fallbacks no longer give each pool wait a fresh timeout (including nested fallbacks); running a statement still has its own timeout. A pool wait reached after the deadline has passed fails at once instead of taking a connection, and a tiered split past the deadline times out instead of degrading to a fresh archive query.
- ClickHouse error text is shortened without scanning the whole message, and keeps its trailing error code.
- `abi_bytes` compares offsets as 64-bit integers, so a large offset returns NULL instead of an integer overflow error.
- Timestamp literal conversion for ClickHouse leaves queries over the length limit unchanged without parsing them, so the length check still rejects them.
- Creating a view prepares its SQL once, so the target table, materialized view and backfill all run the same query.
