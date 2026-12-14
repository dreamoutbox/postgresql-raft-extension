#include "postgres.h"

#include <signal.h>

#include "miscadmin.h"
#include "pgstat.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/proc.h"
#include "utils/guc.h"
#include "utils/wait_event.h"

#include "guc.h"
#include "http.h"
#include "peer_config.h"
#include "pg_raft.h"
#include "raft_glue.h"
#include "shmem.h"
#include "transport.h"
#include "worker.h"

#define PG_RAFT_POLL_SLICE_MS 50

static volatile sig_atomic_t got_sigterm = false;
static volatile sig_atomic_t got_sighup = false;

static void
pg_raft_sigterm_handler(SIGNAL_ARGS)
{
	int			save_errno = errno;

	got_sigterm = true;
	SetLatch(MyLatch);
	errno = save_errno;
}

static void
pg_raft_sighup_handler(SIGNAL_ARGS)
{
	int			save_errno = errno;

	got_sighup = true;
	SetLatch(MyLatch);
	errno = save_errno;
}

void
pg_raft_register_worker(void)
{
	BackgroundWorker worker;

	memset(&worker, 0, sizeof(worker));
	snprintf(worker.bgw_name, BGW_MAXLEN, "pg_raft worker");
	snprintf(worker.bgw_type, BGW_MAXLEN, "pg_raft worker");
	worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
	worker.bgw_start_time = BgWorkerStart_ConsistentState;
	worker.bgw_restart_time = 1;
	snprintf(worker.bgw_library_name, BGW_MAXLEN, "pg_raft");
	snprintf(worker.bgw_function_name, BGW_MAXLEN, "pg_raft_worker_main");
	worker.bgw_main_arg = (Datum) 0;
	worker.bgw_notify_pid = 0;

	RegisterBackgroundWorker(&worker);
}

static void
on_http_readable(void *ctx)
{
	pg_raft_http_handle_readable((PgRaftHttp *) ctx);
}

void
pg_raft_worker_main(Datum main_arg)
{
	PgRaftPeerConfig peers[PG_RAFT_MAX_PEERS];
	PgRaftTransport *transport = NULL;
	PgRaftGlue *glue = NULL;
	PgRaftHttp *http = NULL;
	int			peer_count = 0;
	char		errbuf[256];

	(void) main_arg;

	pqsignal(SIGTERM, pg_raft_sigterm_handler);
	pqsignal(SIGHUP, pg_raft_sighup_handler);
	pqsignal(SIGPIPE, SIG_IGN);
	BackgroundWorkerUnblockSignals();

	BackgroundWorkerInitializeConnection("postgres", NULL, 0);

	if (!pg_raft_parse_peers(pg_raft_peers_str, peers, PG_RAFT_MAX_PEERS,
							 &peer_count, errbuf, sizeof(errbuf)))
	{
		ereport(ERROR,
				(errmsg("pg_raft: failed to parse pg_raft.peers: %s", errbuf)));
	}

	pg_raft_shmem_init_peers(pg_raft_node_id, peers, peer_count);

	if (pg_raft_node_id > 0 && peer_count > 0)
	{
		glue = pg_raft_glue_create(pg_raft_node_id,
								   peers,
								   peer_count,
								   pg_raft_state_dir,
								   pg_raft_election_timeout_ms,
								   pg_raft_heartbeat_ms);
		if (glue == NULL)
			ereport(ERROR, (errmsg("pg_raft: failed to initialize Raft core")));

		transport = pg_raft_transport_create(pg_raft_node_id,
											 pg_raft_listen_port,
											 peers,
											 peer_count,
											 pg_raft_glue_on_frame,
											 glue);
		if (transport == NULL)
		{
			pg_raft_glue_destroy(glue);
			ereport(ERROR,
					(errmsg("pg_raft: failed to initialize TCP transport on port %d",
							pg_raft_listen_port)));
		}

		pg_raft_glue_set_transport(glue, transport);

		if (pg_raft_http_port > 0)
		{
			http = pg_raft_http_create(pg_raft_http_port, glue);
			if (http != NULL)
				pg_raft_transport_set_extra_fd(transport,
											   pg_raft_http_listen_fd(http),
											   on_http_readable,
											   http);
		}
	}

	ereport(LOG,
			(errmsg("pg_raft worker started: node_id=%d listen_port=%d http_port=%d peers=%d state_dir=%s",
					pg_raft_node_id,
					pg_raft_listen_port,
					pg_raft_http_port,
					peer_count,
					pg_raft_state_dir ? pg_raft_state_dir : "")));

	while (!got_sigterm)
	{
		if (transport != NULL)
		{
			pg_raft_transport_poll(transport, PG_RAFT_POLL_SLICE_MS);
			if (glue != NULL)
				pg_raft_glue_tick(glue, pg_raft_monotonic_ms());
		}
		else
		{
			(void) WaitLatch(MyLatch,
							 WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
							 pg_raft_heartbeat_ms,
							 PG_WAIT_EXTENSION);
			ResetLatch(MyLatch);
		}

		if (got_sighup)
		{
			got_sighup = false;
			ProcessConfigFile(PGC_SIGHUP);
			pg_raft_glue_reload_timings(glue, pg_raft_election_timeout_ms, pg_raft_heartbeat_ms);
			ereport(LOG,
					(errmsg("pg_raft worker reloaded config: heartbeat_ms=%d election_timeout_ms=%d",
							pg_raft_heartbeat_ms, pg_raft_election_timeout_ms)));
		}
	}

	pg_raft_transport_set_extra_fd(transport, -1, NULL, NULL);
	pg_raft_http_destroy(http);
	pg_raft_transport_destroy(transport);
	pg_raft_glue_destroy(glue);
	ereport(LOG, (errmsg("pg_raft worker shutting down (node_id=%d)", pg_raft_node_id)));
	proc_exit(0);
}
