---
tidx: patch
---

PostgreSQL queries that read ClickHouse through the `ch.*` foreign tables now also reject line breaks in string literals, the `json` and `jsonb` types, and the `#>` and `#>>` operators. Queries can no longer name the `ch` or `tiered` schemas directly; the routes that read ClickHouse resolve bare table names to them.
