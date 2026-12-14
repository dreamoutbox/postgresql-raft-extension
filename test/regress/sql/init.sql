CREATE EXTENSION pg_raft;

SELECT raft.version();

SELECT name, setting
FROM pg_settings
WHERE name LIKE 'pg_raft.%'
ORDER BY name;

SELECT count(*) > 0 AS worker_running
FROM pg_stat_activity
WHERE backend_type = 'pg_raft worker';

SELECT node_id, host, port, is_self, connected
FROM raft.peers()
ORDER BY node_id;

DROP EXTENSION pg_raft;
