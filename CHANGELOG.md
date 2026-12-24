# Changelog

## `tidx@1.1.0`

### Minor Changes

- View creation and deletion (`POST /views`, `DELETE /views/{name}`) now resolve the client differently when tidx runs behind a reverse proxy. A new `http.trusted_proxies` list names the proxies whose `X-Forwarded-For` is believed; the client it yields must be in `trusted_cidrs`. `X-Real-IP` is no longer read, and a trusted proxy that forwards no resolvable `X-Forwarded-For` is rejected. A connection from outside `trusted_proxies` that sends `X-Forwarded-For`, `X-Real-IP` or `Forwarded` is rejected too, so a same-host proxy missing from the list cannot pass every caller off as loopback. If you previously listed a proxy in `trusted_cidrs`, move it to `trusted_proxies`; an address in `trusted_proxies` is never a direct client, so run `tidx views` from another address. In both lists an IPv4 address matches entries written in IPv4 or IPv4-mapped IPv6 form, however the peer or the chain spells it. Requests that carry an `Origin` header are also rejected, so a browser, including one reaching the API through DNS rebinding, can no longer mutate views; `tidx views` and curl are unaffected. Both lists are read together once per request and reload together. (by Matthias Seitz, [#503](https://github.com/tempoxyz/tidx/pull/503))
- Indexed blocks that contain Tempo configurable-account transactions (TIP-1107). Such blocks previously failed to decode (`data did not match any variant of untagged enum BlockTransactions`) and stopped sync. Pinned the Tempo crates to the `tempo/v1.19.1` release, which includes configurable-account signatures (tempoxyz/tempo#8750). `txs.signature_type` records configurable-account signatures, sent directly or as an access key, as `3`. (by @jxom, [#395](https://github.com/tempoxyz/tidx/pull/395))

### Patch Changes

- Status now reports backfill as complete once block 1 is indexed on chains without a retention window, with no blocks remaining and no backfill ETA, and `tidx_synced` is reported as 0 for a gap-fill tick that cannot read the chain head instead of 1. (by Matthias Seitz, [#428](https://github.com/tempoxyz/tidx/pull/428))
- `/query` now rejects more than 16 `signature` params, and a query whose SQL and signatures together exceed 65,536 bytes, before rewriting it. Event signatures are applied to the SQL in a single pass, and the rewrite runs off the async worker threads, so a request with many signatures can no longer stall the API. Concurrent preparations are bounded by the available parallelism, and a dropped request keeps its slot until its job finishes. (by Matthias Seitz, [#422](https://github.com/tempoxyz/tidx/pull/422))
- Realtime sync now saves its tip for a batch that was already written before returning an error from fetching the next batch, so a retry no longer starts below rows that are stored. Writing a batch also replaces the transactions, logs and receipts stored for every block in it, including blocks the new version has no rows for. (by Matthias Seitz, [#426](https://github.com/tempoxyz/tidx/pull/426))
- The ClickHouse client now fails over to the next instance only on transport errors, and on a 502 or 503 from a proxy in front of the instance, which it tells apart from ClickHouse's own errors by their missing `X-ClickHouse-Exception-Code` header. Error text from the server is no longer inspected, so a query that makes ClickHouse echo words such as "connection refused" can no longer replay on every failover instance or move all queries to another one.
- The ClickHouse client no longer follows HTTP redirects. A redirect from a configured ClickHouse URL, or from a proxy in front of it, fails the query instead of sending the credentials and the SQL to another host.
- A query that ClickHouse aborts after it has started streaming results, such as one that hits its execution time limit, now returns an error. Before, the exception ClickHouse wrote into the response was ignored and the partial rows were returned as a complete result. (by Matthias Seitz, [#506](https://github.com/tempoxyz/tidx/pull/506))
- ClickHouse queries can no longer call `arrayReduce`, `arrayReduceInRanges` or `initializeAggregation`, which take an aggregate function name as a string, or the `IgnoreSet` variants of the `IN` functions, such as `inIgnoreSet`. Call aggregate functions directly, and use the `IN` operator. (by Kamil Szczygieł, [#513](https://github.com/tempoxyz/tidx/pull/513))
- Bound the PostgreSQL and ClickHouse ports in the root and local development compose files to `127.0.0.1`, as the production compose file already does, so their default credentials are no longer reachable from other hosts. (by Matthias Seitz, [#502](https://github.com/tempoxyz/tidx/pull/502))
- `dex_ohlc_1m` prices each fill at its order's state when the fill executed. A fully filled flip order flips in place, keeping its order id, and emits `OrderFlipped` instead of a new `OrderPlaced`, so candles used to price every later fill with the order's original side and tick. The new public `dex_order_events` table decodes both events into one row per order state, and the candles take the latest row before each fill. Candles also read their sources with `FINAL`, so fills duplicated by a replayed block range no longer inflate volumes and fill counts before parts merge. On upgrade, `dex_order_events` is filled from the indexed logs during schema setup, and candles are rebuilt by their next scheduled refresh. (by Matthias Seitz, [#507](https://github.com/tempoxyz/tidx/pull/507))
- PostgreSQL queries that read ClickHouse through the `ch.*` foreign tables, either with `engine=postgres&source=clickhouse` or as a tiered fallback, now reject backslashes in string literals and the JSON operators `->` and `->>`, which don't keep their PostgreSQL meaning when translated for ClickHouse. Queries served by PostgreSQL tables are unchanged. (by Kamil Szczygieł, [#510](https://github.com/tempoxyz/tidx/pull/510))
- PostgreSQL queries that read ClickHouse through the `ch.*` foreign tables now also reject line breaks in string literals, the `json` and `jsonb` types, and the `#>` and `#>>` operators. Queries can no longer name the `ch` or `tiered` schemas directly; the routes that read ClickHouse resolve bare table names to them. (by alpharush, [#511](https://github.com/tempoxyz/tidx/pull/511))
- Without a ClickHouse sink, the PostgreSQL hot-window reconciler fills missing blocks only up to the tip realtime sync has reached, so a block it fetched above the tip can no longer be replaced by a different block at that height without a parent hash check. After a restart it waits until realtime sync is within its tail window of the head before checking gaps or moving the hot boundary, so the range realtime skips is filled on the next tick and the pruner cannot drop realtime's parent hash anchor. Gap detection also counts each block height once, so a duplicate row for a height no longer hides a missing one. (by Matthias Seitz, [#427](https://github.com/tempoxyz/tidx/pull/427))
- PostgreSQL queries now reject an unquoted `ONLY` before a table name (`FROM ONLY t`). PostgreSQL reads that as the table `t`, while the query validator read a table named `only` with the alias `t`, so the two disagreed on which table the query reads. A quoted `"only"` is still an ordinary name. (by @horsefacts, [#483](https://github.com/tempoxyz/tidx/pull/483))
- PostgreSQL queries now reject text that PostgreSQL lexes differently from the query validator: a `--` comment containing a carriage return not followed by a newline, raw string literals (`r'...'`, `r"""..."""`) and double-quoted byte strings (`b"..."`). PostgreSQL ends the comment at the carriage return and has no such literals, so part of the query ran without being validated. Comments ending in `\r\n` are still accepted, and tiered queries apply the same checks before any part runs on ClickHouse. (by Matthias Seitz, [#432](https://github.com/tempoxyz/tidx/pull/432))
- Fixed PostgreSQL `/query` result-size limits. Responses are now charged their exact JSON size (quotes, escapes and separators), so escape-heavy strings can no longer exceed the 10 MiB result limit. The data PostgreSQL sends is bounded separately at 40 MiB by wire length: cells returned as `null`, such as arrays or `txs.calls`, count only `null` towards the 10 MiB response limit but their full size towards the 40 MiB read limit. Cells of any type over 1 MiB are rejected, and a result may hold at most 1,000,000 cells. (by Matthias Seitz, [#423](https://github.com/tempoxyz/tidx/pull/423))
- PostgreSQL `/query` now refuses to send a row larger than 10 MiB as text, so a single huge value such as `string_agg` over a large table can no longer make the API buffer it before the result limits apply; such a query fails with `Query result row exceeded 10485760 bytes`. (by Matthias Seitz, [#430](https://github.com/tempoxyz/tidx/pull/430))
- PostgreSQL queries now reject ClickHouse-only syntax that PostgreSQL cannot run: `ORDER BY ... WITH FILL`, `INTERPOLATE`, and parametric calls such as `f(a)(b)`. The query validator returns a clear error for them instead of passing the statement through to the database. (by Matthias Seitz, [#424](https://github.com/tempoxyz/tidx/pull/424))
- Event filters no longer change a quoted table alias that contains adjacent quotes or a backslash before a quote when rewriting a qualified column such as `"q""""r".amount`. The rewritten query now names the same relation as the `FROM` clause instead of failing or binding to another one. (by Matthias Seitz, [#425](https://github.com/tempoxyz/tidx/pull/425))
- PostgreSQL and tiered queries return the full decimal value of finite NUMERIC columns, including uint256 balances. ClickHouse queries preserve 128-bit and 256-bit integers when the server sends unquoted JSON numbers. On ClickHouse 25.8 and later, which sends them unquoted by default, these columns change from JSON numbers to strings. NUMERIC values that were too large to decode change from `null` to strings. The ClickHouse decoder limits type metadata it inspects to 64 KiB per column and 32 nested type constructors. (by Matthias Seitz, [#438](https://github.com/tempoxyz/tidx/pull/438))
- Query validation now rejects unquoted identifiers containing `@` or `#`, backtick-quoted identifiers, non-numeric placeholders, invalid dollar-quote tags, non-ASCII whitespace separators in PostgreSQL queries, and ambiguous unquoted SQL reserved keywords and unsupported infix operators in PostgreSQL and ClickHouse queries. (by @jxom, [#484](https://github.com/tempoxyz/tidx/pull/484))
- Sync now rejects a block's receipts when their numeric fields disagree with the block, instead of storing rows under the wrong keys. Each receipt must carry the block's number and its transaction's index, each log must carry the block's hash and number and its transaction's hash and index, and log indices must strictly increase across the block and fit the stored 32-bit index, so a duplicated, reordered or oversized log index can no longer silently drop a log during block sync. The receipt repair worker, which re-fetches receipts only for blocks stored without them, does not run these checks yet. (by Matthias Seitz, [#501](https://github.com/tempoxyz/tidx/pull/501))
- Follow-ups to recent query, retention and streaming changes:
- Live query streams count the initial chain-tip lookup against the stream's duration limit.
- Waits for a pooled connection share one deadline per request, so retries and fallbacks no longer give each pool wait a fresh timeout (including nested fallbacks); running a statement still has its own timeout. A pool wait reached after the deadline has passed fails at once instead of taking a connection, and a tiered split past the deadline times out instead of degrading to a fresh archive query. When an archive fallback is available, a tiered split's PostgreSQL pool wait ends 250ms (or half the remaining time, if less) before the request deadline, so a busy pool still leaves time to serve the query from the archive.
- ClickHouse error text is shortened without scanning the whole message, and keeps its trailing error code.
- `abi_bytes` compares offsets as 64-bit integers, so a large offset returns NULL instead of an integer overflow error.
- Timestamp literal conversion for ClickHouse leaves queries over the length limit unchanged without parsing them, so the length check still rejects them.
- Creating a view prepares its SQL once, so the target table, materialized view and backfill all run the same query. (by @jxom, [#490](https://github.com/tempoxyz/tidx/pull/490))
- Chain indexing retries transient sync engine startup failures. The CLI supplies the required header when creating and deleting materialized views and asks for the final API URL if the server redirects either operation. View row counts are no longer reported as 0 when ClickHouse sends unquoted integers. A live query whose per-block SQL cannot be prepared emits one error and closes the stream.
- PostgreSQL and tiered queries reject continued escape-string literals. If a request ends during statement preparation, its PostgreSQL connection keeps its pool slot while outstanding work drains. The pool discards the session if cleanup cannot be confirmed and releases the slot after at most 70 seconds if the server stops replying. (by Matthias Seitz, [#438](https://github.com/tempoxyz/tidx/pull/438))
- The tiered hot-window reconciler now skips a tick, and retries shortly after, when the RPC node reports a head older than the hot window while realtime sync has already stored newer blocks. Previously a stale backend, for example behind a load balancer, could move the PostgreSQL hot boundary below blocks that were already pruned, so tiered queries for that range returned no rows until the next reconcile. It also waits when `pg_keep` grew and the lagging head is below the current boundary, where the boundary would otherwise move down after restoring blocks only up to that head. A head only a few blocks behind still reconciles normally. (by Matthias Seitz, [#505](https://github.com/tempoxyz/tidx/pull/505))
- A query that ends with a `;` no longer fails with a syntax error. The validator accepts semicolons around a statement, but the row limit appended to PostgreSQL queries and the subquery wrapped around ClickHouse queries ended up behind the semicolon. Delimiters around the statement are now cut off after validation, on the PostgreSQL, ClickHouse and tiered paths alike, while semicolons inside string literals are kept.
- Creating a view from a set operation such as `UNION ALL` no longer duplicates rows. The empty-table `LIMIT 0` bound to the last arm only, so the table was created with the rows of every other arm and the backfill inserted them again. The view body is now wrapped as a subquery for that statement, and a view body ending in `;` works in all the statements it is embedded in. (by Matthias Seitz, [#504](https://github.com/tempoxyz/tidx/pull/504))
- `http.trusted_cidrs` and `http.trusted_proxies` now reject entries with bits set past the prefix (such as `100.64.0.1/10`) and IPv4-mapped entries with a prefix below 96 (such as `::ffff:100.64.0.0/10`, which covered far more than the IPv4 range it names). A mapped entry is stored as its IPv4 network, so `::ffff:100.64.0.0/106` is `100.64.0.0/10`. The README now states that the default `trusted_cidrs` is loopback and that a same-host forwarder which adds no `X-Forwarded-For` makes every caller it relays an admin. (by @jxom, [#508](https://github.com/tempoxyz/tidx/pull/508))

## `tidx@1.0.1`

### Patch Changes

- Realtime sync now recovers when PostgreSQL stops answering, such as after a failover: database connections time out instead of hanging, and `/health` returns 503 while a realtime sync tick has been stuck for more than 120 seconds, so the orchestrator restarts the indexer. (by Kartik, [#407](https://github.com/tempoxyz/tidx/pull/407))

## `tidx@1.0.0`

### Major Changes

**Breaking:** Moved PostgreSQL chain settings into a nested `[chains.postgres]` section (`url`, `password_env`, `api_url`, `api_password_env`), removing the root-level `pg_url`, `pg_password_env`, `api_pg_url`, and `api_pg_password_env` fields.
  ```diff
   [[chains]]
   name = "mainnet"
   chain_id = 4217
   rpc_url = "https://rpc.tempo.xyz"
  -pg_url = "postgres://user@host:5432/tidx_mainnet"
  -pg_password_env = "TIDX_PG_PASSWORD"
  -api_pg_url = "postgres://user@host:5432/tidx_mainnet_r"
  -api_pg_password_env = "TIDX_API_PG_PASSWORD"
  +
  +[chains.postgres]
  +url = "postgres://user@host:5432/tidx_mainnet"
  +password_env = "TIDX_PG_PASSWORD"
  +api_url = "postgres://user@host:5432/tidx_mainnet_r"
  +api_password_env = "TIDX_API_PG_PASSWORD"
  ```
  (by @jxom, [#254](https://github.com/tempoxyz/tidx/pull/254))

### Minor Changes

- Added optional API settings: `http.max_concurrent_queries` and `http.max_live_connections` (previously fixed at 32 and 20), `chains.postgres.api_pool_size` (previously fixed at 16) and, for `tidx serve`, `chains.postgres.api_pool_wait_ms` and a separate ClickHouse `api_user`/`api_password_env` for read-only query credentials. Every default matches the previous behavior. (by FromTheRain, [#399](https://github.com/tempoxyz/tidx/pull/399))
- Changed tiered-storage backfill to write full history directly from RPC to ClickHouse, then hydrate PostgreSQL's configured hot window from checkpointed ClickHouse archive ranges. PostgreSQL storage is now bounded during initial sync, historical RPC work is not duplicated, and increasing `pg_keep` restores the additional hot range before moving the query boundary. (by Kamil Szczygieł, [#261](https://github.com/tempoxyz/tidx/pull/261))
- Added optional `chains.clickhouse.api_url` and `api_failover_urls` so `tidx serve` can query a ClickHouse replica dedicated to API reads while `tidx sync` writes to `url`; unset, serve keeps using `url` and `failover_urls`. The ClickHouse engine now also returns to its primary instance after a failover: it retries the primary every 30 seconds instead of staying on the failover instance until restart. (by FromTheRain, [#404](https://github.com/tempoxyz/tidx/pull/404))
- Added `dex_ohlc_1m`, a refreshable ClickHouse materialized view that rolls `dex_fills` into per-minute OHLC candles keyed by `(token, bucket)`, removing the 1000-fill in-memory bucketing cap on the OHLC endpoint and enabling multi-month windows with the work moved off the request path. (by @jxom, [#228](https://github.com/tempoxyz/tidx/pull/228))
- Tagged every database query an API request runs with `tidx/<route>/<caller>/<request_id>` (ClickHouse `log_comment`, PostgreSQL `application_name`), taking the caller from the `x-tidx-caller` header and the request ID from `x-request-id` (echoed on the response), and added `tidx_api_queries_total` / `tidx_api_query_duration_seconds` by route and status. Added `tidx query-log` to rank expensive API queries from ClickHouse's query_log and pg_stat_statements, and `tidx replay` to replay captured traffic against an endpoint and record a latency baseline. (by FromTheRain, [#403](https://github.com/tempoxyz/tidx/pull/403))
- Added `tidx sync` (indexer only) and `tidx serve` (stateless, read-only HTTP API) so the API can scale horizontally without running extra indexers. Serve skips migrations, database creation and ClickHouse DDL, builds its ClickHouse engines from config, and drives live query streams by polling `sync_state` on the database it reads. `tidx up` is unchanged. Also fixed `tidx up --no-watch` leaving `engine=clickhouse` queries unavailable. (by FromTheRain, [#398](https://github.com/tempoxyz/tidx/pull/398))
- Added support for the Tempo T6 network upgrade (TIP-1028 receive policies, TIP-1049 admin keys). Excluded the `ReceivePolicyGuard` precompile (`0xb10c...`) from holder/balance derivation so blocked transfers no longer credit the guard as a fake holder, while leaving raw `token_transfers`/`token_supply` movement intact. Added a one-time post-derived migration that deletes any pre-existing guard rows from `token_holder_deltas`/`address_holder_deltas` (a no-op on fresh deployments) so historical balances and refreshable holder aggregates stop counting the guard. Pinned the Tempo crates to the T6 release commit. (by @stevencartavia, [#244](https://github.com/tempoxyz/tidx/pull/244))
- Added tiered storage: with `[chains.retention]`, PostgreSQL keeps a hot window of recent blocks and prunes the rest once durable in the ClickHouse archive.
  ```diff
   [[chains]]
   name = "mainnet"
   chain_id = 4217
   rpc_url = "https://rpc.tempo.xyz"
  
   [chains.clickhouse]
   enabled = true
   url = "http://clickhouse:8123"
  +
  +[chains.retention]
  +pg_keep = "30d"
  ```
  (by @jxom, [#254](https://github.com/tempoxyz/tidx/pull/254))

### Patch Changes

- Fixed backfill-first mode skipping the blocks above the highest stored block after a lagging restart, and the blocks realtime sync jumped over after falling more than ten blocks behind. Both ranges stayed missing until the next restart; they are now backfilled before realtime sync starts and caught up in order afterwards. (by Matthias Seitz, [#355](https://github.com/tempoxyz/tidx/pull/355))
- Fixed receipts and logs being dropped or attached to the wrong block when the RPC node answers a block and its receipts inconsistently. Per-item batch errors and truncated batch responses now fail the fetch, and receipts are only written when they carry the hash and transactions of the block they are stored with. Batch responses are matched by request ID so out-of-order replies remain valid; missing, duplicate, and unexpected IDs are rejected. (by Matthias Seitz, [#354](https://github.com/tempoxyz/tidx/pull/354))
- Fixed PostgreSQL `/query` validation accepting unbounded `lpad` and `rpad` lengths. The length must now be an integer literal no larger than 1024, so oversized padding is rejected before the database builds it. (by Matthias Seitz, [#349](https://github.com/tempoxyz/tidx/pull/349))
- Added ClickHouse projections and bloom filters for common block, log, receipt, and transaction access paths, requiring ClickHouse 25.11 or newer. (by @jxom, [#297](https://github.com/tempoxyz/tidx/pull/297))
- Sped up decoding of ClickHouse query results about fourfold. Queries now request `JSONCompact`, whose rows are arrays in column order, and are deserialized directly instead of through a JSON tree that was cloned cell by cell. Result bodies are also about a fifth smaller. (by Matthias Seitz, [#365](https://github.com/tempoxyz/tidx/pull/365))
- Fixed ClickHouse query validation accepting calls to functions that reach external systems, other servers, local files, or programs, such as `gcs`, `azureBlobStorage`, `iceberg`, `cluster`, and `executable`. These are now rejected like `url` and `s3`. (by Matthias Seitz, [#352](https://github.com/tempoxyz/tidx/pull/352))
- Capped ClickHouse working memory at 1 GiB per public API query, so array-building functions can no longer allocate up to the server profile's limit before the result caps apply. Internal queries and the indexer's own writes are unaffected. (by Matthias Seitz, [#350](https://github.com/tempoxyz/tidx/pull/350))
- Added `replicated_database` option under `[chains.clickhouse]`. When enabled, the sink creates the database with `ENGINE = Replicated` and rewrites MergeTree-family table engines to their `Replicated*` counterparts, so schema and data replicate across self-hosted multi-replica clusters coordinated by Keeper. Defaults to off; ClickHouse Cloud and single-node deployments are unaffected. (by Kamil Szczygieł, [#252](https://github.com/tempoxyz/tidx/pull/252))
- Fixed ClickHouse failover classification so client timeouts stop immediately while non-timeout transport and protocol failures try a healthy secondary. (by @jxom, [#287](https://github.com/tempoxyz/tidx/pull/287))
- Fixed ClickHouse query validation to check functions and tables in every clause of a query. `TOP` and `IN` with a single identifier are now rejected; use `LIMIT` and `=` or a subquery instead. (by Matthias Seitz, [#357](https://github.com/tempoxyz/tidx/pull/357))
- Bound the PostgreSQL, ClickHouse, Prometheus and Grafana ports in the production compose file to `127.0.0.1`, so their default credentials are no longer reachable from other hosts. (by Matthias Seitz, [#347](https://github.com/tempoxyz/tidx/pull/347))
- Bounded the `dex_ohlc_1m` refresh: the join now only loads orders that were filled inside the retention window instead of every order ever placed, and the refresh carries explicit memory and thread limits. (by Matthias Seitz, [#348](https://github.com/tempoxyz/tidx/pull/348))
- Fixed the Docker installer skipping `clickhouse-config.xml`, `prometheus.yml` and `alerts.yml`, which the production compose file bind-mounts and Docker otherwise creates as empty directories. Failed downloads now abort the install instead of being saved as the file. (by Matthias Seitz, [#358](https://github.com/tempoxyz/tidx/pull/358))
- Fixed duplicate, stale, or missing ClickHouse rows across retries, reorgs, partial writes, and startup backfills using bounded canonical-row repair, fresh deduplication generations, and durable handoffs. (by @jxom, [#280](https://github.com/tempoxyz/tidx/pull/280))
- Fixed the ClickHouse sink failing against ClickHouse 26.9+ with `decompression error: incorrect magic number` by requesting LZ4-framed responses via `network_compression_method=lz4`. (by Matthias Seitz, [#371](https://github.com/tempoxyz/tidx/pull/371))
- Fixed `engine=clickhouse` returning timestamps without a timezone (`2026-09-11 22:38:08.000`), which JavaScript and Python parse as local time. Native ClickHouse timestamps now use the same RFC 3339 UTC format as PostgreSQL (`2026-09-11T22:38:08+00:00`). (by @emmajam, [#342](https://github.com/tempoxyz/tidx/pull/342))
- Fixed ClickHouse set operations with trailing ordering or limits, including case-insensitive aliases and unresolved compound outputs, by hoisting clauses into a derived-table wrapper. (by @jxom, [#285](https://github.com/tempoxyz/tidx/pull/285))
- Fixed unquoted and repeated indexed event equality filters. Topic pushdown now edits individual WHERE predicates on a directly named event table, including safe event scans inside subqueries and CTEs. Filters on joined or derived columns and grouped expressions keep their decoded references. PostgreSQL short fixed-byte comparisons outside this path still require explicit `\x` literals. (by Matthias Seitz, [#373](https://github.com/tempoxyz/tidx/pull/373))
- Fixed PostgreSQL-over-ClickHouse (`engine=postgres&source=clickhouse`) queries returning `columns: []` for an empty event result. Column names now come from the statement prepared inside the query transaction. (by @emmajam, [#342](https://github.com/tempoxyz/tidx/pull/342))
- Fixed `bytes1`–`bytes31` event parameters returning the whole zero-padded 32-byte ABI word instead of exactly N bytes on every query engine, so a `bytes4` value now reads `0xdeadbeef` rather than `0xdeadbeef000…000`. Signatures with a `bytesN` width outside 1–32 are now rejected.
- Filters must now compare against the N-byte value: `WHERE "tag" = '0xdeadbeef'` matches, while the padded 32-byte literal no longer does. Equality filters on indexed `bytesN` params are pushed down to the topic column, so they match on every engine and use the topic index. On PostgreSQL, filters on non-indexed values shorter than 20 bytes need a `'\x…'` literal, since only `'0x…'` literals of 40+ hex digits are converted to bytea. ClickHouse materialized views created from a `bytesN` signature keep the padded values until they are recreated. (by @emmajam, [#342](https://github.com/tempoxyz/tidx/pull/342))
- Fixed PostgreSQL `/query` results returning `null` for `float4`, `timestamp` (without time zone), and `char(n)` columns. `timestamp` values are read as UTC and formatted as RFC 3339 like `timestamptz`. (by Matthias Seitz, [#370](https://github.com/tempoxyz/tidx/pull/370))
- Fixed event-query predicate pushdown dropping incremental Earn deposits by turning OR-based pagination cursors into contradictory AND filters. Only required WHERE conjuncts from a single, unambiguous reference to the matching event table are pushed down; shared event sources retain their consumer-specific filters. (by @decofe, [#311](https://github.com/tempoxyz/tidx/pull/311))
- Sped up PostgreSQL hot-window hydration in retention-enabled deployments. The first block of the hot window is now looked up once per weekly boundary instead of by a binary search over RPC on every tick, and each scan of the hot window for gaps now hydrates every gap it finds instead of stopping after one batch per worker. (by Matthias Seitz, [#364](https://github.com/tempoxyz/tidx/pull/364))
- Raised the public `/query` concurrency limit from eight to 32 requests. (by @jxom, [#299](https://github.com/tempoxyz/tidx/pull/299))
- Reduced PostgreSQL load of gap-fill on a synced chain. The check that runs every two seconds now counts only the blocks above `synced_num` instead of every block since the prune floor, and the full range is verified on start and every ten minutes. (by Matthias Seitz, [#361](https://github.com/tempoxyz/tidx/pull/361))
- Live `/query` streams now rewrite and validate their per-block query once per stream instead of for every new block. The block number is bound as a query parameter, which saves about 25 µs of CPU per block and subscriber for plain queries and about 130 µs for queries with event signatures. (by Matthias Seitz, [#374](https://github.com/tempoxyz/tidx/pull/374))
- Counted every statement of a live `/query` stream against the API query concurrency limit. The limit previously covered a live request only until its SSE response started, so open streams ran their statements on top of it. (by Matthias Seitz, [#351](https://github.com/tempoxyz/tidx/pull/351))
- Sped up converting PostgreSQL `/query` results to JSON, most noticeably for BYTEA-heavy results such as raw logs. Response output is unchanged. (by Matthias Seitz, [#369](https://github.com/tempoxyz/tidx/pull/369))
- Cut PostgreSQL write latency for small batches about fourfold. Batches are now written with one `INSERT ... SELECT FROM unnest(...)` per table instead of a temporary staging table, a COPY and an `INSERT ... SELECT`, and all statements of a batch are sent without waiting for each other, so a write takes about four round trips instead of about forty and no longer creates and drops temporary tables. (by Matthias Seitz, [#367](https://github.com/tempoxyz/tidx/pull/367))
- Added PostgreSQL head-page indexes for sender, fee payer, and indexed-address lookups, built concurrently per partition with interrupted-build recovery. (by @jxom, [#288](https://github.com/tempoxyz/tidx/pull/288))
- Added PostgreSQL log indexes for contract event history and indexed-address lookups, built concurrently per partition with interrupted-build recovery. (by @jxom, [#282](https://github.com/tempoxyz/tidx/pull/282))
- Fixed `/query` errors flattening PostgreSQL failures to `db error`; the server message and SQLSTATE code (e.g. `division by zero (22012)`) now surface, and statement timeouts classify as timeouts. (by @jxom, [#284](https://github.com/tempoxyz/tidx/pull/284))
- Fixed PostgreSQL `/query` validation skipping the characters argument of `trim()`, which let a subquery there read tables the validator otherwise rejects, such as `pg_authid`. The argument is now validated like the rest of the expression. (by @jxom, [#376](https://github.com/tempoxyz/tidx/pull/376))
- Reduced PostgreSQL write latency on partitioned installs. The deletes that replace a batch's existing txs, logs and receipts are now bounded by the batch's block timestamps, so PostgreSQL plans and scans only the weekly partitions around the batch instead of every partition. (by Matthias Seitz, [#363](https://github.com/tempoxyz/tidx/pull/363))
- Reduced PostgreSQL round trips per `/query` request from seven to five, and from fifteen to five for `engine=postgres-via-clickhouse`. Session settings are sent in one batch together with statement preparation, and the tiered prune-boundary lookup no longer prepares its statement. Result types are resolved before execution so composite columns cannot stall the result stream. (by Matthias Seitz, [#372](https://github.com/tempoxyz/tidx/pull/372))
- Fixed reorg handling skipping the replaced blocks: the sync pointers are now rewound to the fork point and realtime sync refetches the chain from there instead of writing the batch that exposed the reorg. The parent hash of a pipelined batch is now checked after the previous batch is committed, so two consecutive batches from different forks are no longer written. (by Matthias Seitz, [#356](https://github.com/tempoxyz/tidx/pull/356))
- Improved sync throughput against RPC endpoints that limit batch sizes. Oversized block and receipt batches are now split into halves that are fetched concurrently, and the accepted batch size is remembered for a minute so later ranges are requested in batches that fit instead of being rejected and split again. (by Matthias Seitz, [#359](https://github.com/tempoxyz/tidx/pull/359))
- Tiered storage bootstrap now creates a `tidx_clickhouse` user mapping for the PostgreSQL role in `postgres.api_url`, alongside the indexer role's mapping. API queries that fall back to the pg_clickhouse FDW (`ch.*` / `tiered.*`) no longer fail with `user mapping not found` when a separate API role is configured. (by Kamil Szczygieł, [#378](https://github.com/tempoxyz/tidx/pull/378))
- Fixed tiered split queries erroring on PostgreSQL availability failures; they now degrade to the full-history ClickHouse archive while preserving PostgreSQL semantic errors. (by @jxom, [#286](https://github.com/tempoxyz/tidx/pull/286))
- Stored holder balance deltas as unsigned `UInt256` magnitude with the sign carried in `leg`. (by @jxom, [#247](https://github.com/tempoxyz/tidx/pull/247))

## `tidx@0.7.0`

### Minor Changes

- Added `address_balances_snapshot`, a refreshable ClickHouse materialized view that pre-aggregates per-address token balances from `address_holder_deltas`, so hot account balance pages and counts hit a holder-keyed range instead of re-aggregating tens of millions of delta rows.
- Added decoded stablecoin-DEX event tables `dex_pairs`, `dex_orders`, and `dex_fills` as insert-time ClickHouse materialized views over `logs`. `dex_fills` denormalizes the `OrderFilled`/`OrderPlaced` join at ingest (token, side, tick attached per fill, ordered by `(token, block_num, log_idx)`), turning pair-swap and OHLC scans into a primary-key range read instead of a join plus correlated subquery. (by @jxom, [#227](https://github.com/tempoxyz/tidx/pull/227))
- Added `dex_pair_liquidity`, a ClickHouse view that joins `dex_pairs` to the DEX escrow balances in `token_balances_snapshot`, so the exchange pairs-by-liquidity endpoint can read ranked pairs directly instead of over-fetching escrow balances and intersecting base/quote pairs in memory. (by @jxom, [#227](https://github.com/tempoxyz/tidx/pull/227))
- Added `token_holder_counts`, a refreshable ClickHouse materialized view that pre-aggregates per-token holder counts from `token_balances_snapshot`, so token detail and holder endpoints hit a point lookup instead of a high-cardinality `count()` scan over every holder row. (by @jxom, [#226](https://github.com/tempoxyz/tidx/pull/226))

### Patch Changes

- Denormalized the tx-level `type` and `fee_token` onto the ClickHouse `receipts` table (populated from the matching tx at ingest, with a migration for existing deployments), so receipt-list queries no longer have to join `txs` to read those fields. (by @jxom, [#230](https://github.com/tempoxyz/tidx/pull/230))

## `tidx@0.6.1`

### Patch Changes

- Added `token_balances_snapshot`, a refreshable ClickHouse materialized view that pre-aggregates holder balances from `token_holder_deltas` on a schedule so holder counts and listings hit the primary key instead of timing out on high-cardinality tokens. (by @jxom, [#208](https://github.com/tempoxyz/tidx/pull/208))

## `tidx@0.6.0`

### Minor Changes

- Added ClickHouse materialized views for token and address analytics: `token_transfers`, `token_balances`, `token_supply`, `token_approvals`, `token_transfer_stats`, `token_metadata`, `address_transfers`, `address_balances`, `address_txs`, and `contract_creations`. Available when running with `engine="clickhouse"`. (by @jxom, [#198](https://github.com/tempoxyz/tidx/pull/198))
- Removed pgroll runtime support so PostgreSQL schema upgrades are handled by tidx's idempotent startup migrations.

## `tidx@0.5.6`

### Patch Changes

- Added a `consensus_proposer` column to the `blocks` table for `TIP-1031` (by @0xrusowsky, [#178](https://github.com/tempoxyz/tidx/pull/178))

## `tidx@0.5.5`

### Patch Changes

- Harden PostgreSQL SQL validation by fixing CTE scope handling, schema-qualified table checks, recursive depth accounting, LIMIT ALL rejection, and traversal of previously unchecked AST clauses. (by @BrendanRyan, [#179](https://github.com/tempoxyz/tidx/pull/179))
- Validate public ClickHouse queries, block system catalogs and dangerous table functions, enforce ClickHouse request timeouts, and validate view SELECT SQL before execution. (by @BrendanRyan, [#180](https://github.com/tempoxyz/tidx/pull/180))
- Bound PostgreSQL query result processing by streaming rows with a hard request limit and appending automatic LIMIT clauses on a separate line. (by @BrendanRyan, [#181](https://github.com/tempoxyz/tidx/pull/181))
- Hardened view administration by failing closed for trusted CIDR checks, rejecting malformed CIDR configuration, hot-reloading active trusted CIDRs, and requiring an explicit admin mutation header. (by @BrendanRyan, [#182](https://github.com/tempoxyz/tidx/pull/182))

## `tidx@0.5.4`

### Patch Changes

- Added pgroll support to the tidx binary and Docker image, including bundled (by @o-az, [#175](https://github.com/tempoxyz/tidx/pull/175))

## `tidx@0.5.3`

### Patch Changes

- Fixed a migration ordering issue. (by @o-az, [#172](https://github.com/tempoxyz/tidx/pull/172))

## `tidx@0.5.2`

### Patch Changes

- Added support for virtual address detection (by @o-az, [#170](https://github.com/tempoxyz/tidx/pull/170))

## `tidx@0.5.1`

### Patch Changes

- feat: /status endpoint & remove Andantino references (by @o-az, [#149](https://github.com/tempoxyz/tidx/pull/149))

## `tidx@0.5.0`

### Minor Changes

- ### Performance
- **Parallel PG and CH writes** — `SinkSet` now writes to PostgreSQL and ClickHouse concurrently using `tokio::join!` instead of sequentially. ([#122](https://github.com/tempoxyz/tidx/pull/122))
- **Parallel block/tx/log/receipt writes** — Within each batch, all four table writes run concurrently within a single PG transaction. ([#124](https://github.com/tempoxyz/tidx/pull/124))
- **Single PG transaction for batch writes** — Wraps all COPY operations in one transaction to reduce WAL flushes and round-trips. ([#138](https://github.com/tempoxyz/tidx/pull/138))
- **Staging table ON CONFLICT DO NOTHING** — Replaced DELETE+COPY with staging table pattern for idempotent upserts without lock contention. ([#129](https://github.com/tempoxyz/tidx/pull/129))
- **Bare CREATE TEMP TABLE** — Removed `LIKE` clause from temp table creation for faster DDL. ([#135](https://github.com/tempoxyz/tidx/pull/135), [#143](https://github.com/tempoxyz/tidx/pull/143))
- **Single transaction for realtime writes** — Realtime block+tx writes use a single transaction for atomicity and reduced overhead. ([#144](https://github.com/tempoxyz/tidx/pull/144))
- **Drop redundant indexes** — Removed `idx_logs_topic1` (covered by composite), `idx_txs_selector` expression index, and all redundant ASC indexes. ([#121](https://github.com/tempoxyz/tidx/pull/121), [#133](https://github.com/tempoxyz/tidx/pull/133), [#137](https://github.com/tempoxyz/tidx/pull/137))
- **Bounded gap detection** — Gap detection query is now bounded by `max(tip_num)` to avoid full-table scans. ([#127](https://github.com/tempoxyz/tidx/pull/127))
- **Pool size and concurrency tuning** — Increased pool size to 48 and reduced backfill semaphore to 6 for better throughput. ([#130](https://github.com/tempoxyz/tidx/pull/130))
- **Statement timeout in pool config** — Moved `statement_timeout=0` to pool-level config instead of per-connection SET. ([#123](https://github.com/tempoxyz/tidx/pull/123))
- **Adaptive receipt backfill** — Batch UPDATE txs once per tick instead of per-range, with adaptive range splitting on RPC response too large errors. ([#116](https://github.com/tempoxyz/tidx/pull/116), [#117](https://github.com/tempoxyz/tidx/pull/117), [#118](https://github.com/tempoxyz/tidx/pull/118))
- **Faster ClickHouse backfill** — Improved CH backfill performance with retry on failure instead of giving up. ([#108](https://github.com/tempoxyz/tidx/pull/108), [#109](https://github.com/tempoxyz/tidx/pull/109))
- ### Features
- **Read replica support** — New `api_pg_url` and `api_pg_password_env` config options to route API queries to a separate PostgreSQL read replica. ([#119](https://github.com/tempoxyz/tidx/pull/119))
- **Filter pushdown for raw columns** — `address`, `block_num`, `tx_hash`, and other raw log columns in event CTE queries are now pushed down into the inner WHERE clause for index utilization. ([#113](https://github.com/tempoxyz/tidx/pull/113))
- **CLI short flags** — All `tidx query` flags now have short aliases: `-u` (url), `-n` (chain-id), `-e` (engine), `-f` (format), `-l` (limit), `-s` (signature), `-t` (timeout). ([#145](https://github.com/tempoxyz/tidx/pull/145))
- **Basic auth in CLI** — `--url http://user:pass@host:8080` extracts credentials and sends them as HTTP basic auth. ([#145](https://github.com/tempoxyz/tidx/pull/145))
- **TOON output format** — New `-f toon` output format using token-efficient notation for LLM consumption. ([#145](https://github.com/tempoxyz/tidx/pull/145))
- **ClickHouse HTTP basic auth** — Support `user` and `password_env` in `[chains.clickhouse]` config. ([#105](https://github.com/tempoxyz/tidx/pull/105))
- **Agent skills** — Added `querying-tempo` and `indexing-tempo` skills for AI-assisted development. ([#145](https://github.com/tempoxyz/tidx/pull/145))
- ### Fixes
- **Realtime receipt/log sync** — Receipts and logs are now fetched inline during realtime sync instead of relying on separate backfill. ([#141](https://github.com/tempoxyz/tidx/pull/141))
- **Atomic receipt backfill writes** — Receipt backfill writes are now atomic to prevent partial state on failure. ([#142](https://github.com/tempoxyz/tidx/pull/142))
- **Native PG transactions for writers** — All writer functions use native transactions instead of manual BEGIN/COMMIT. ([#128](https://github.com/tempoxyz/tidx/pull/128))
- **Restore per-connection statement_timeout** — Fixed statement timeout being lost after pool-level config change. ([#132](https://github.com/tempoxyz/tidx/pull/132))
- **Populate txs.gas_used** — Fixed `gas_used` not being populated on the `txs` table. ([#115](https://github.com/tempoxyz/tidx/pull/115))
- **Cap receipt backfill batch range** — Capped to 10 blocks to prevent RPC timeouts. ([#116](https://github.com/tempoxyz/tidx/pull/116))
- **Correct backfill metrics** — Fixed `backfill_remaining_blocks` metric in gap-fill paths. ([#110](https://github.com/tempoxyz/tidx/pull/110))
- **Persist CH backfill cursor** — ClickHouse backfill cursor is now persisted in PG to prevent gaps after restart. ([#107](https://github.com/tempoxyz/tidx/pull/107))
- **ClickHouse native-tls** — Enabled native-tls for ClickHouse HTTPS connections. ([#106](https://github.com/tempoxyz/tidx/pull/106))
- **Basic auth in rate limit bypass** — Fixed rate limit bypass to support Basic auth scheme. ([#111](https://github.com/tempoxyz/tidx/pull/111))
- **Remove API rate limiting** — Removed rate limiting from the query API. ([#112](https://github.com/tempoxyz/tidx/pull/112))
- **Docker image tag** — Use `latest` tag for tidx Docker image. ([#146](https://github.com/tempoxyz/tidx/pull/146))
- ### Tests
- **Gap detection tests** — Added `has_gaps` integration tests. ([#131](https://github.com/tempoxyz/tidx/pull/131)) (by @jxom, [#147](https://github.com/tempoxyz/tidx/pull/147))

## `tidx@0.4.0`

### Minor Changes

- ### Dual-Sink Architecture & ClickHouse Direct-Write
- Migrated ClickHouse from MaterializedPostgreSQL replication to a direct-write dual-sink architecture. Data is now written to both PostgreSQL (primary) and ClickHouse (secondary) in parallel using the official `clickhouse` crate with RowBinary format and LZ4 compression.
**New features:**
- **Dual-sink fan-out writer** — new `SinkSet` abstraction writes to PG and optionally CH in sequence. CH failures are fatal and propagate to the caller. Reorg deletes cascade to both sinks. ([#89](https://github.com/tempoxyz/tidx/pull/89))
- **ClickHouse direct-write sink** — replaces reqwest/JSONEachRow with the official `clickhouse` crate. Uses typed `Row`-derived wire structs, chunked inserts (2,000 rows/chunk), retry with exponential backoff (3 attempts), and per-chunk send/end timeouts. ([#101](https://github.com/tempoxyz/tidx/pull/101))
- **Automatic CH backfill from PG** — on startup, each table is independently backfilled from its PG high-water mark using block-range pagination (5,000 blocks/batch) with short-lived connections to avoid blocking autovacuum. ([#89](https://github.com/tempoxyz/tidx/pull/89))
- **ReplacingMergeTree** — CH tables use `ReplacingMergeTree()` for idempotent writes, allowing safe retries without duplicate data after background merges. ([#101](https://github.com/tempoxyz/tidx/pull/101))
- **Per-sink write rates in status** — rolling block/sec rate tracker for each sink, displayed in both CLI and HTTP status endpoints. ([#90](https://github.com/tempoxyz/tidx/pull/90))
- **Instant status via in-memory watermarks** — per-table high-water marks and row counts tracked with atomics, eliminating table scans from status queries. Seeded from DB on startup for immediate accuracy. ([#91](https://github.com/tempoxyz/tidx/pull/91), [#97](https://github.com/tempoxyz/tidx/pull/97), [#98](https://github.com/tempoxyz/tidx/pull/98))
- **Improved status display** — blocks show backfill progress as percentage, other tables show row counts, backfill ETA based on sync rate, and gap count. ([#93](https://github.com/tempoxyz/tidx/pull/93), [#94](https://github.com/tempoxyz/tidx/pull/94), [#99](https://github.com/tempoxyz/tidx/pull/99))
**Fixes:**
- Terminate stale PG connections before migrations to prevent DDL lock contention on container restart. ([#95](https://github.com/tempoxyz/tidx/pull/95))
- Retry sync engine creation on transient RPC failures with 10s backoff. ([#96](https://github.com/tempoxyz/tidx/pull/96))
- Sanitize all format-interpolated SQL identifiers (database names, table names, view order_by columns, engine parameter) against injection. Whitelist known tables, validate identifiers, and restrict engine to allowed MergeTree variants. ([#102](https://github.com/tempoxyz/tidx/pull/102)) (by @jxom, [#103](https://github.com/tempoxyz/tidx/pull/103))

## `tidx@0.3.1`

### Patch Changes

- Fixed array type parsing in event signatures (`uint256[]`, `uint256[N]`) which previously returned "Invalid uint size". Added missing SQL functions to query allowlist (`date`, `date_part`, `to_char`, `array_agg`, `string_agg`, etc.). Removed references to non-existent `token_holders`/`token_balances` tables. (by @jxom, [#84](https://github.com/tempoxyz/tidx/pull/84))

## `tidx@0.3.0`

### Minor Changes

- Added support for multiple event signatures per query. The HTTP API now accepts repeated `signature` query params (`?signature=Transfer(...)&signature=Approval(...)`) and the CLI accepts multiple `-s` flags. Each signature generates a separate CTE, enabling cross-event queries like `SELECT * FROM Transfer UNION ALL SELECT * FROM Approval`. (by @jxom, [#83](https://github.com/tempoxyz/tidx/pull/83))

### Patch Changes

- Hardened SQL query API: replaced string-based injection with AST manipulation, switched from function blocklist to allowlist, added table allowlist, enforced reject-by-default expression validation, capped LIMIT/depth/size, and locked down API role with connection and resource limits. (by @jxom, [f9da1eb](https://github.com/tempoxyz/tidx/commit/f9da1eb))

## 0.2.0 (2026-02-06)

### Minor Changes

- Support PostgreSQL password via environment variable. Add `pg_password_env` config option to inject the password from an env var into `pg_url` at runtime, avoiding plaintext passwords in config files. Existing configs without `pg_password_env` work unchanged. (by @GeorgiosKonstantopoulos, [#72](https://github.com/tempoxyz/tidx/pull/72))
- Add ClickHouse failover support for multi-instance per chain. Reads go to the primary instance; connection-level errors (refused/timeout/DNS) trigger automatic failover to the next instance. Each instance runs its own MaterializedPostgreSQL replication. Configure with `failover_urls` in `[chains.clickhouse]`. Existing single-URL configs work unchanged. (by @GeorgiosKonstantopoulos, [#71](https://github.com/tempoxyz/tidx/pull/71))

### Patch Changes

- Handle SIGTERM for graceful container shutdown. Previously only SIGINT (ctrl-c) triggered graceful shutdown; now SIGTERM from Kubernetes/Docker also triggers the same broadcast for clean connection draining. (by @GeorgiosKonstantopoulos, [#71](https://github.com/tempoxyz/tidx/pull/71))

## 0.2.0 (2026-02-06)

### Minor Changes

- Add ClickHouse failover support for multi-instance per chain. Reads go to the primary instance; connection-level errors (refused/timeout/DNS) trigger automatic failover to the next instance. Each instance runs its own MaterializedPostgreSQL replication. Configure with `failover_urls` in `[chains.clickhouse]`. Existing single-URL configs work unchanged. (by @tempo-ai, [a74f174](https://github.com/tempoxyz/tidx/commit/a74f174))

## 0.1.3 (2026-02-03)

### Patch Changes

- Trigger release. (by @jxom, [4f89896](https://github.com/tempoxyz/tidx/commit/4f89896))

## 0.1.2 (2026-02-03)

### Patch Changes

- Fix ClickHouse DDL statement handling. DDL statements like `CREATE DATABASE` and `CREATE TABLE` return empty responses, which previously caused JSON parsing errors. Now handles empty responses gracefully. (by @jxom, [09573e1](https://github.com/tempoxyz/tidx/commit/09573e1))

## 0.1.1 (2026-02-03)

### Patch Changes

- Fix ClickHouse hex literal handling for MaterializedPostgreSQL.
**Input**: Use `concat(char(92), 'x...')` instead of `'\x...'` for WHERE clause comparisons because ClickHouse interprets `\x` as an escape sequence.
**Output**: Convert `\x...` to `0x...` in query results for standard Ethereum hex format, matching PostgreSQL behavior. (by @jxom, [e15afa5](https://github.com/tempoxyz/tidx/commit/e15afa5))

## 0.1.0 (2026-02-03)

### Minor Changes

- Add predicate pushdown for indexed event parameters.
- Rewrites SQL filters like `"from" = '0x...'` to `topic1 = '0x000...'` to enable index usage
- Add `signature` parameter to `/views` API for automatic CTE generation and decoding
- Support both PostgreSQL and ClickHouse query engines (by @jxom, [0bca021](https://github.com/tempoxyz/tidx/commit/0bca021))

### Patch Changes

- Fix hex literal conversion to preserve `0x` prefix in concat expressions.
- The naive `replace("'0x", "'\\x")` was incorrectly converting `concat('0x', ...)` to `concat('\x', ...)`, causing addresses to display as `\x...` instead of `0x...`. Now uses regex to only convert hex literals with 40+ characters. (by @jxom, [0bca021](https://github.com/tempoxyz/tidx/commit/0bca021))

## 0.0.37 (2026-02-03)

### Patch Changes

- Adds columns array to the /views?chainId=... response with column names and types. (by @jxom, [c2001e4](https://github.com/tempoxyz/tidx/commit/c2001e4))

## 0.0.36 (2026-02-03)

### Patch Changes

- Initial release. (by @jxom, [9bba8d5](https://github.com/tempoxyz/tidx/commit/9bba8d5))
