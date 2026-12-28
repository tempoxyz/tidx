---
tidx: patch
---

Bound the PostgreSQL and ClickHouse ports in the root and local development compose files to `127.0.0.1`, as the production compose file already does, so their default credentials are no longer reachable from other hosts.
