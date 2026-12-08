---
tidx: patch
---

PostgreSQL queries now reject an unquoted `ONLY` before a table name (`FROM ONLY t`). PostgreSQL reads that as the table `t`, while the query validator read a table named `only` with the alias `t`, so the two disagreed on which table the query reads. A quoted `"only"` is still an ordinary name.
