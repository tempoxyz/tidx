-- The pre-release 0.4 catalog already has clickhouse_server_version and
-- clickhouse_query, but predates clickhouse_perform and still has the raw helper.
\echo Use "ALTER EXTENSION pg_clickhouse UPDATE TO '0.11'" to load this file. \quit

DROP FUNCTION clickhouse_raw_query(text, text);

CREATE PROCEDURE clickhouse_perform(text, text)
AS 'MODULE_PATHNAME'
LANGUAGE C;

REVOKE EXECUTE ON PROCEDURE clickhouse_perform(text, text) FROM PUBLIC;
