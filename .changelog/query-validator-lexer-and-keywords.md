---
tidx: patch
---

Query validation now rejects unquoted identifiers containing `@` or `#`, backtick-quoted identifiers, non-numeric placeholders, invalid dollar-quote tags, non-ASCII whitespace separators in PostgreSQL queries, and ambiguous unquoted SQL reserved keywords and unsupported infix operators in PostgreSQL and ClickHouse queries.
