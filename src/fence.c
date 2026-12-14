#include "postgres.h"

#include <errno.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>

#include "access/xact.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "utils/snapmgr.h"

#include "fence.h"
#include "pg_actions.h"

static bool
terminate_client_backends(char *errbuf, size_t errbuf_len)
{
	int			spi_rc;
	bool		ok = true;

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();

	if (SPI_connect() != SPI_OK_CONNECT)
	{
		AbortCurrentTransaction();
		snprintf(errbuf, errbuf_len, "SPI_connect failed during read_only fencing");
		return false;
	}

	PushActiveSnapshot(GetTransactionSnapshot());

	spi_rc = SPI_execute(
						 "SELECT pg_terminate_backend(pid) "
						 "FROM pg_stat_activity "
						 "WHERE backend_type = 'client backend' "
						 "  AND pid <> pg_backend_pid()",
						 false,
						 0);
	if (spi_rc != SPI_OK_SELECT)
	{
		ok = false;
		snprintf(errbuf, errbuf_len, "SPI terminate_client_backends failed rc=%d", spi_rc);
	}

	SPI_finish();
	PopActiveSnapshot();
	CommitTransactionCommand();
	pgstat_report_stat(true);
	return ok;
}

bool
pg_raft_fence_primary(PgRaftFenceMode mode,
					  const char *reason,
					  char *errbuf,
					  size_t errbuf_len)
{
	const char *why = (reason != NULL) ? reason : "lost leadership";

	if (mode == PG_RAFT_FENCE_READ_ONLY)
	{
		char		conf_buf[256];

		snprintf(conf_buf, sizeof(conf_buf),
				 "# Managed by pg_raft (FENCED read_only: %s)\n"
				 "default_transaction_read_only = on\n",
				 why);

		ereport(WARNING,
				(errmsg("pg_raft: FENCING primary in read_only mode (%s)", why)));

		if (!pg_raft_write_managed_conf(conf_buf, true, errbuf, errbuf_len))
			return false;

		return terminate_client_backends(errbuf, errbuf_len);
	}

	/*
	 * Default: write default_transaction_read_only = on as defense-in-depth
	 * before issuing fast shutdown (SIGINT), so even if a container supervisor
	 * restarts this node while still isolated, it cannot accept writes until
	 * it either rewinds as a standby or legitimately wins Raft leadership.
	 */
	{
		char		conf_buf[256];

		snprintf(conf_buf, sizeof(conf_buf),
				 "# Managed by pg_raft (FENCED shutdown: %s)\n"
				 "default_transaction_read_only = on\n",
				 why);
		(void) pg_raft_write_managed_conf(conf_buf, false, errbuf, errbuf_len);
	}

	ereport(WARNING,
			(errmsg("pg_raft: FENCING primary via fast shutdown (%s)", why)));

	if (PostmasterPid <= 0)
	{
		snprintf(errbuf, errbuf_len, "invalid PostmasterPid (%d)", PostmasterPid);
		return false;
	}

	if (kill(PostmasterPid, SIGINT) < 0)
	{
		snprintf(errbuf, errbuf_len, "kill(postmaster, SIGINT) failed: %s", strerror(errno));
		return false;
	}

	return true;
}
