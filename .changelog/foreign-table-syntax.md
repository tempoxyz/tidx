---
tidx: patch
---

PostgreSQL queries that read ClickHouse through the `ch.*` foreign tables, either with `engine=postgres&source=clickhouse` or as a tiered fallback, now reject backslashes in string literals and the JSON operators `->` and `->>`, which don't keep their PostgreSQL meaning when translated for ClickHouse. Queries served by PostgreSQL tables are unchanged.
