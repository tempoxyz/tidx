---
tidx: patch
---

Follow-ups to recent query, retention and streaming changes:

- The pruner only drops leftover detached partitions whose week is past the retention cutoff and whose rows are all below the prune line; a leftover blocks partition, or one whose week already lost a table, is dropped too, so the week reads as a gap and hydration refills it; other leftovers are attached back to their parent, without rows whose block is no longer in `blocks`, so their rows stay readable and their week's partition is not blocked. A failure settling one no longer stops the round's pruning.
- Live query streams count the initial chain-tip lookup against the stream's duration limit.
- Waits for a pooled connection share one deadline per request, so retries and fallbacks no longer give each pool wait a fresh timeout (including nested fallbacks); running a statement still has its own timeout. A pool wait reached after the deadline has passed fails at once instead of taking a connection, and a tiered split past the deadline times out instead of degrading to a fresh archive query.
- ClickHouse error text is shortened without scanning the whole message, and keeps its trailing error code.
- `abi_bytes` compares offsets as 64-bit integers, so a large offset returns NULL instead of an integer overflow error.
- Timestamp literal conversion for ClickHouse leaves queries over the length limit unchanged without parsing them, so the length check still rejects them.
- Creating a view prepares its SQL once, so the target table, materialized view and backfill all run the same query.
