---
tidx: patch
---

`/query` now keeps its concurrency permit until a large result has been sent, for up to 30 seconds, so results waiting on a slow client count against `max_concurrent_queries`. After that the response continues while the client reads at 64 KiB/s or faster, and is dropped below that rate. Errors and results of up to 16 KiB release their permit right away. The API also closes a connection when a write makes no progress for 30 seconds.
