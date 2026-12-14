-- pg_raft extension schema and SQL API (version 0.1)
-- Note: PostgreSQL reserves the "pg_" prefix for system schemas, so SQL API
-- objects live in the "raft" schema.

CREATE SCHEMA IF NOT EXISTS raft;

CREATE FUNCTION raft.version()
RETURNS text
AS 'MODULE_PATHNAME', 'pg_raft_version'
LANGUAGE C STRICT IMMUTABLE;

CREATE FUNCTION raft.peers(
    OUT node_id integer,
    OUT host text,
    OUT port integer,
    OUT is_self boolean,
    OUT connected boolean,
    OUT last_seen timestamptz
)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'pg_raft_peers'
LANGUAGE C STRICT VOLATILE;

CREATE FUNCTION raft.status(
    OUT node_id integer,
    OUT role text,
    OUT term bigint,
    OUT voted_for integer,
    OUT leader_id integer,
    OUT commit_index bigint,
    OUT last_log_index bigint,
    OUT last_log_term bigint,
    OUT last_action text,
    OUT last_error text
)
RETURNS record
AS 'MODULE_PATHNAME', 'pg_raft_status'
LANGUAGE C STRICT VOLATILE;
