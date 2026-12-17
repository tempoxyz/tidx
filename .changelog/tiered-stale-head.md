---
tidx: patch
---

The tiered hot-window reconciler now skips a tick, and retries shortly after, when the RPC node reports a head older than the hot window while realtime sync has already stored newer blocks. Previously a stale backend, for example behind a load balancer, could move the PostgreSQL hot boundary below blocks that were already pruned, so tiered queries for that range returned no rows until the next reconcile. A head only a few blocks behind still reconciles normally.
