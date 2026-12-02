---
tidx: patch
---

PostgreSQL and tiered queries return the full decimal value of finite NUMERIC columns, including uint256 balances. ClickHouse queries preserve 128-bit and 256-bit integers when the server sends unquoted JSON numbers. On ClickHouse 25.8 and later, which sends them unquoted by default, these columns change from JSON numbers to strings. NUMERIC values that were too large to decode change from `null` to strings. The ClickHouse decoder limits type metadata it inspects to 64 KiB per column and 32 nested type constructors.
