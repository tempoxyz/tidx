---
tidx: patch
---

PostgreSQL and tiered queries return the full decimal value of finite NUMERIC columns, including uint256 balances. ClickHouse queries preserve 128-bit and 256-bit integers when the server sends unquoted JSON numbers. The ClickHouse decoder limits type metadata it inspects to 64 KiB per column and 32 nested type constructors.
