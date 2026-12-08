---
tidx: patch
---

Follow-ups to recent query, retention and streaming changes:

- The pruner settles leftover detached partitions safely: one in a week past the retention cutoff is dropped as before, and the archive serves its heights once the prune line passes them; one in the hot window is dropped together with its week's rows above the prune line in every table (after rechecking under its lock that it is still detached, with writes to that week held off, lock waits capped at 5s and no statement timeout), since a detached table misses reorg cleanup, so the week reads as a gap that hot-window hydration refills. A failure settling one no longer stops the round's pruning.
- Live query streams count the initial chain-tip lookup against the stream's duration limit.
- Waits for a pooled connection share one deadline per request, so retries and fallbacks no longer give each pool wait a fresh timeout (including nested fallbacks); running a statement still has its own timeout. A pool wait reached after the deadline has passed fails at once instead of taking a connection, and a tiered split past the deadline times out instead of degrading to a fresh archive query.
- ClickHouse error text is shortened without scanning the whole message, and keeps its trailing error code.
- `abi_bytes` compares offsets as 64-bit integers, so a large offset returns NULL instead of an integer overflow error.
- Timestamp literal conversion for ClickHouse leaves queries over the length limit unchanged without parsing them, so the length check still rejects them.
- Creating a view prepares its SQL once, so the target table, materialized view and backfill all run the same query.
