-- pg_raft extension schema and SQL API (version 0.1)
-- Note: PostgreSQL reserves the "pg_" prefix for system schemas, so SQL API
-- objects live in the "raft" schema.

CREATE SCHEMA IF NOT EXISTS raft;

CREATE FUNCTION raft.version()
RETURNS text
AS 'MODULE_PATHNAME', 'pg_raft_version'
LANGUAGE C STRICT IMMUTABLE;
