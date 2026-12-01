---
tidx: patch
---

Chain indexing retries transient sync engine startup failures. The CLI supplies the required header when creating and deleting materialized views and asks for the final API URL if the server redirects either operation. View row counts are no longer reported as 0 when ClickHouse sends unquoted integers. A live query whose per-block SQL cannot be prepared emits one error and closes the stream.

PostgreSQL and tiered queries reject continued escape-string literals. PostgreSQL query sessions are discarded when a request ends during statement preparation and cleanup cannot be confirmed.
