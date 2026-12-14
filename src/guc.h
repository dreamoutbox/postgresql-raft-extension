#ifndef PG_RAFT_GUC_H
#define PG_RAFT_GUC_H

/* GUC backing variables exposed across pg_raft modules. */
extern int	pg_raft_node_id;
extern char *pg_raft_peers_str;
extern int	pg_raft_listen_port;
extern int	pg_raft_http_port;
extern char *pg_raft_state_dir;
extern int	pg_raft_election_timeout_ms;
extern int	pg_raft_heartbeat_ms;
extern char *pg_raft_replication_conninfo;
extern int	pg_raft_fence_mode;
extern int	pg_raft_sync_mode;

/*
 * Register all pg_raft.* GUC parameters with PostgreSQL.
 * Must be called once during _PG_init().
 */
void		pg_raft_register_gucs(void);

#endif /* PG_RAFT_GUC_H */
