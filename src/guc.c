#include "postgres.h"

#include "utils/guc.h"

#include "fence.h"
#include "guc.h"
#include "peer_config.h"
#include "pg_raft.h"
#include "sync_mode.h"

int			pg_raft_node_id = 0;
char	   *pg_raft_peers_str = NULL;
int			pg_raft_listen_port = PG_RAFT_DEFAULT_PORT;
int			pg_raft_http_port = PG_RAFT_DEFAULT_HTTP_PORT;
char	   *pg_raft_state_dir = NULL;
int			pg_raft_election_timeout_ms = PG_RAFT_DEFAULT_ELECTION_TIMEOUT_MS;
int			pg_raft_heartbeat_ms = PG_RAFT_DEFAULT_HEARTBEAT_MS;
char	   *pg_raft_replication_conninfo = NULL;
int			pg_raft_fence_mode = PG_RAFT_FENCE_SHUTDOWN;
int			pg_raft_sync_mode = PG_RAFT_SYNC_OFF;

static const struct config_enum_entry fence_mode_options[] = {
	{"shutdown", PG_RAFT_FENCE_SHUTDOWN, false},
	{"read_only", PG_RAFT_FENCE_READ_ONLY, false},
	{NULL, 0, false}
};

static const struct config_enum_entry sync_mode_options[] = {
	{"off", PG_RAFT_SYNC_OFF, false},
	{"quorum", PG_RAFT_SYNC_QUORUM, false},
	{NULL, 0, false}
};

static bool
check_peers_guc(char **newval, void **extra, GucSource source)
{
	char		errbuf[256];

	(void) extra;
	(void) source;

	if (!pg_raft_parse_peers(*newval, NULL, PG_RAFT_MAX_PEERS, NULL, errbuf, sizeof(errbuf)))
	{
		GUC_check_errdetail("%s", errbuf);
		return false;
	}

	return true;
}

static bool
check_state_dir_guc(char **newval, void **extra, GucSource source)
{
	(void) extra;
	(void) source;

	if (*newval == NULL || (*newval)[0] == '\0')
	{
		GUC_check_errdetail("pg_raft.state_dir must not be empty");
		return false;
	}

	return true;
}

static bool
check_replication_conninfo_guc(char **newval, void **extra, GucSource source)
{
	(void) extra;
	(void) source;

	if (*newval == NULL || (*newval)[0] == '\0')
	{
		GUC_check_errdetail("pg_raft.replication_conninfo must not be empty");
		return false;
	}

	if (strstr(*newval, "{host}") == NULL)
	{
		GUC_check_errdetail("pg_raft.replication_conninfo must contain a {host} placeholder");
		return false;
	}

	return true;
}

void
pg_raft_register_gucs(void)
{
	DefineCustomIntVariable("pg_raft.node_id",
							"Unique Raft node identifier (0 disables the worker).",
							NULL,
							&pg_raft_node_id,
							0,
							0,
							PG_RAFT_MAX_NODE_ID,
							PGC_POSTMASTER,
							0,
							NULL,
							NULL,
							NULL);

	DefineCustomStringVariable("pg_raft.peers",
							   "Comma-separated list of cluster peers (<id>@<host>:<port>).",
							   NULL,
							   &pg_raft_peers_str,
							   "",
							   PGC_POSTMASTER,
							   0,
							   check_peers_guc,
							   NULL,
							   NULL);

	DefineCustomIntVariable("pg_raft.listen_port",
							"TCP port for inter-node Raft communication.",
							NULL,
							&pg_raft_listen_port,
							PG_RAFT_DEFAULT_PORT,
							PG_RAFT_MIN_PORT,
							PG_RAFT_MAX_PORT,
							PGC_POSTMASTER,
							0,
							NULL,
							NULL,
							NULL);

	DefineCustomIntVariable("pg_raft.http_port",
							"TCP port for HTTP health-check endpoints (/primary, /replica, /health); 0 disables.",
							NULL,
							&pg_raft_http_port,
							PG_RAFT_DEFAULT_HTTP_PORT,
							0,
							PG_RAFT_MAX_PORT,
							PGC_POSTMASTER,
							0,
							NULL,
							NULL,
							NULL);

	DefineCustomStringVariable("pg_raft.state_dir",
							   "Directory storing persistent Raft term, vote, log, and status.",
							   NULL,
							   &pg_raft_state_dir,
							   "/var/lib/pg_raft",
							   PGC_POSTMASTER,
							   0,
							   check_state_dir_guc,
							   NULL,
							   NULL);

	DefineCustomIntVariable("pg_raft.election_timeout_ms",
							"Raft election timeout in milliseconds.",
							NULL,
							&pg_raft_election_timeout_ms,
							PG_RAFT_DEFAULT_ELECTION_TIMEOUT_MS,
							100,
							60000,
							PGC_SIGHUP,
							GUC_UNIT_MS,
							NULL,
							NULL,
							NULL);

	DefineCustomIntVariable("pg_raft.heartbeat_ms",
							"Raft leader heartbeat interval in milliseconds.",
							NULL,
							&pg_raft_heartbeat_ms,
							PG_RAFT_DEFAULT_HEARTBEAT_MS,
							20,
							10000,
							PGC_SIGHUP,
							GUC_UNIT_MS,
							NULL,
							NULL,
							NULL);

	DefineCustomStringVariable("pg_raft.replication_conninfo",
							   "Template for primary_conninfo using {host} and {appname} placeholders.",
							   NULL,
							   &pg_raft_replication_conninfo,
							   "host={host} port=5432 user=postgres password=postgres application_name={appname}",
							   PGC_SIGHUP,
							   0,
							   check_replication_conninfo_guc,
							   NULL,
							   NULL);

	DefineCustomEnumVariable("pg_raft.fence_mode",
							 "Fencing action when a primary loses Raft leadership or quorum.",
							 NULL,
							 &pg_raft_fence_mode,
							 PG_RAFT_FENCE_SHUTDOWN,
							 fence_mode_options,
							 PGC_SIGHUP,
							 0,
							 NULL,
							 NULL,
							 NULL);

	DefineCustomEnumVariable("pg_raft.sync_mode",
							 "Synchronous replication durability guard (off or quorum).",
							 NULL,
							 &pg_raft_sync_mode,
							 PG_RAFT_SYNC_OFF,
							 sync_mode_options,
							 PGC_SIGHUP,
							 0,
							 NULL,
							 NULL,
							 NULL);

	MarkGUCPrefixReserved("pg_raft");
}
