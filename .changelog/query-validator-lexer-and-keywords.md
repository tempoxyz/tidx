---
tidx: patch
---

Query validation now rejects unquoted identifiers containing `@` or `#`, backtick-quoted identifiers, non-numeric placeholders, non-ASCII whitespace separators, invalid dollar-quote tags, and unquoted SQL reserved keywords parsed as identifier, relation, collation, or window names in PostgreSQL and ClickHouse queries.
