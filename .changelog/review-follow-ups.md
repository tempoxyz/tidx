---
tidx: patch
---

Follow-ups to recent query, retention and streaming changes:

- Live query streams count the initial chain-tip lookup against the stream's duration limit.
- Waits for a pooled connection share one deadline per request, so retries and fallbacks no longer give each pool wait a fresh timeout (including nested fallbacks); running a statement still has its own timeout. A pool wait reached after the deadline has passed fails at once instead of taking a connection, and a tiered split past the deadline times out instead of degrading to a fresh archive query. When an archive fallback is available, a tiered split's PostgreSQL pool wait ends 250ms (or half the remaining time, if less) before the request deadline, so a busy pool still leaves time to serve the query from the archive.
- ClickHouse error text is shortened without scanning the whole message, and keeps its trailing error code.
- `abi_bytes` compares offsets as 64-bit integers, so a large offset returns NULL instead of an integer overflow error.
- Timestamp literal conversion for ClickHouse leaves queries over the length limit unchanged without parsing them, so the length check still rejects them.
- Creating a view prepares its SQL once, so the target table, materialized view and backfill all run the same query.
