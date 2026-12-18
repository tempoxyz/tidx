---
tidx: patch
---

The tiered hot-window reconciler now skips a tick, and retries shortly after, when the RPC node reports a head older than the hot window while realtime sync has already stored newer blocks. Previously a stale backend, for example behind a load balancer, could move the PostgreSQL hot boundary below blocks that were already pruned, so tiered queries for that range returned no rows until the next reconcile. It also waits when `pg_keep` grew and the lagging head is at or below the current boundary, where the boundary would otherwise move down after restoring blocks only up to that head. A head only a few blocks behind still reconciles normally.
