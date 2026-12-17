---
tidx: patch
---

A query that ends with a `;` no longer fails with a syntax error. The validator accepts semicolons around a statement, but the row limit appended to PostgreSQL queries and the subquery wrapped around ClickHouse queries ended up behind the semicolon. Delimiters around the statement are now cut off after validation, on the PostgreSQL, ClickHouse and tiered paths alike, while semicolons inside string literals are kept.

Creating a view from a set operation such as `UNION ALL` no longer duplicates rows. The empty-table `LIMIT 0` bound to the last arm only, so the table was created with the rows of every other arm and the backfill inserted them again. The view body is now wrapped as a subquery for that statement, and a view body ending in `;` works in all the statements it is embedded in.
