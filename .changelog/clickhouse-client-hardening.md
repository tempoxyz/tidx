---
tidx: patch
---

The ClickHouse client now fails over to the next instance only on transport errors, and on a 502 or 503 from a proxy in front of the instance, which it tells apart from ClickHouse's own errors by their missing `X-ClickHouse-Exception-Code` header. Error text from the server is no longer inspected, so a query that makes ClickHouse echo words such as "connection refused" can no longer replay on every failover instance or move all queries to another one.

The ClickHouse client no longer follows HTTP redirects. A redirect from a configured ClickHouse URL, or from a proxy in front of it, fails the query instead of sending the credentials and the SQL to another host.

A query that ClickHouse aborts after it has started streaming results, such as one that hits its execution time limit, now returns an error. Before, the exception ClickHouse wrote into the response was ignored and the partial rows were returned as a complete result.
