#include "postgres.h"

#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#include "access/xact.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "pgstat.h"
#include "utils/guc.h"
#include "utils/snapmgr.h"

#include "guc.h"
#include "pg_actions.h"
#include "raft_cmd.h"

#define PG_RAFT_CONF_PATH_MAX 512

static void
set_err(char *errbuf, size_t errbuf_len, const char *msg)
{
	if (errbuf != NULL && errbuf_len > 0)
		strlcpy(errbuf, msg, errbuf_len);
}

static bool
resolve_managed_conf_paths(char *final_path, size_t final_cap,
						   char *tmp_path, size_t tmp_cap)
{
	const char *cfg = ConfigFileName;
	const char *slash;
	size_t		dir_len;

	if (cfg == NULL || cfg[0] == '\0')
		return false;

	slash = strrchr(cfg, '/');
	if (slash == NULL)
	{
		if (snprintf(final_path, final_cap, "pg_raft.conf") >= (int) final_cap ||
			snprintf(tmp_path, tmp_cap, "pg_raft.conf.tmp") >= (int) tmp_cap)
			return false;
		return true;
	}

	dir_len = (size_t) (slash - cfg);
	if (snprintf(final_path, final_cap, "%.*s/pg_raft.conf", (int) dir_len, cfg) >= (int) final_cap ||
		snprintf(tmp_path, tmp_cap, "%.*s/pg_raft.conf.tmp", (int) dir_len, cfg) >= (int) tmp_cap)
		return false;

	return true;
}

/* Escape single quotes inside a PostgreSQL string literal for postgresql.conf. */
static bool
escape_pg_conf_value(const char *src, char *dst, size_t dst_cap)
{
	size_t		pos = 0;

	if (src == NULL || dst == NULL || dst_cap == 0)
		return false;

	for (size_t i = 0; src[i] != '\0'; i++)
	{
		if (src[i] == '\'' || src[i] == '\\')
		{
			if (pos + 2 >= dst_cap)
				return false;
			dst[pos++] = '\\';
			dst[pos++] = src[i];
		}
		else
		{
			if (pos + 1 >= dst_cap)
				return false;
			dst[pos++] = src[i];
		}
	}
	dst[pos] = '\0';
	return true;
}

bool
pg_raft_write_managed_conf(const char *content,
						   bool reload_postmaster,
						   char *errbuf,
						   size_t errbuf_len)
{
	char		final_path[PG_RAFT_CONF_PATH_MAX];
	char		tmp_path[PG_RAFT_CONF_PATH_MAX];
	size_t		len;
	size_t		written = 0;
	int			fd;

	if (content == NULL)
	{
		set_err(errbuf, errbuf_len, "null config content");
		return false;
	}

	if (!resolve_managed_conf_paths(final_path, sizeof(final_path),
									tmp_path, sizeof(tmp_path)))
	{
		set_err(errbuf, errbuf_len, "cannot resolve pg_raft.conf path");
		return false;
	}

	fd = open(tmp_path, O_WRONLY | O_CREAT | O_TRUNC, 0644);
	if (fd < 0)
	{
		snprintf(errbuf, errbuf_len, "open(%s) failed: %s", tmp_path, strerror(errno));
		return false;
	}

	len = strlen(content);
	while (written < len)
	{
		ssize_t		n = write(fd, content + written, len - written);

		if (n < 0)
		{
			if (errno == EINTR)
				continue;
			snprintf(errbuf, errbuf_len, "write(%s) failed: %s", tmp_path, strerror(errno));
			close(fd);
			unlink(tmp_path);
			return false;
		}
		written += (size_t) n;
	}

	if (fsync(fd) < 0)
	{
		snprintf(errbuf, errbuf_len, "fsync(%s) failed: %s", tmp_path, strerror(errno));
		close(fd);
		unlink(tmp_path);
		return false;
	}

	close(fd);
	(void) chmod(tmp_path, 0644);

	if (rename(tmp_path, final_path) < 0)
	{
		snprintf(errbuf, errbuf_len, "rename(%s -> %s) failed: %s",
				 tmp_path, final_path, strerror(errno));
		unlink(tmp_path);
		return false;
	}

	if (reload_postmaster && PostmasterPid > 0)
	{
		if (kill(PostmasterPid, SIGHUP) < 0)
		{
			snprintf(errbuf, errbuf_len, "kill(postmaster, SIGHUP) failed: %s", strerror(errno));
			return false;
		}
	}

	return true;
}

bool
pg_raft_action_configure_primary(int self_id,
								 const PgRaftPeerConfig *peers,
								 int peer_count,
								 PgRaftSyncMode sync_mode,
								 uint64_t term,
								 bool reload_postmaster,
								 char *errbuf,
								 size_t errbuf_len)
{
	char		sync_names[512];
	char		conf_buf[768];

	if (sync_mode == PG_RAFT_SYNC_QUORUM)
	{
		if (!pg_raft_format_sync_standby_names(self_id, peers, peer_count,
											   sync_names, sizeof(sync_names)))
		{
			set_err(errbuf, errbuf_len, "failed to format synchronous_standby_names");
			return false;
		}
		snprintf(conf_buf, sizeof(conf_buf),
				 "# Managed by pg_raft (primary, term %llu, sync_mode=quorum)\n"
				 "default_transaction_read_only = off\n"
				 "synchronous_standby_names = '%s'\n"
				 "synchronous_commit = on\n",
				 (unsigned long long) term,
				 sync_names);
	}
	else
	{
		snprintf(conf_buf, sizeof(conf_buf),
				 "# Managed by pg_raft (primary, term %llu, sync_mode=off)\n"
				 "default_transaction_read_only = off\n"
				 "synchronous_standby_names = ''\n",
				 (unsigned long long) term);
	}

	return pg_raft_write_managed_conf(conf_buf, reload_postmaster, errbuf, errbuf_len);
}

bool
pg_raft_action_promote(int self_id,
					   const PgRaftPeerConfig *peers,
					   int peer_count,
					   PgRaftSyncMode sync_mode,
					   uint64_t term,
					   char *errbuf,
					   size_t errbuf_len)
{
	int			spi_rc;
	bool		ok = true;

	/*
	 * Configure primary settings (including synchronous_standby_names in quorum
	 * mode) and reload before pg_promote so the new primary never opens for
	 * async writes when quorum sync mode is enabled.
	 */
	if (!pg_raft_action_configure_primary(self_id, peers, peer_count, sync_mode,
										  term, true, errbuf, errbuf_len))
		ereport(WARNING, (errmsg("pg_raft: could not write primary pg_raft.conf before promote: %s", errbuf)));

	SetCurrentStatementStartTimestamp();
	StartTransactionCommand();

	if (SPI_connect() != SPI_OK_CONNECT)
	{
		AbortCurrentTransaction();
		set_err(errbuf, errbuf_len, "SPI_connect failed during promote");
		return false;
	}

	PushActiveSnapshot(GetTransactionSnapshot());

	/*
	 * Use wait=false so the Raft worker returns immediately and keeps sending
	 * heartbeats while the startup process completes promotion.
	 */
	spi_rc = SPI_execute("SELECT pg_promote(false)", false, 1);
	if (spi_rc != SPI_OK_SELECT)
	{
		ok = false;
		snprintf(errbuf, errbuf_len, "SPI pg_promote(false) failed with rc=%d", spi_rc);
	}

	SPI_finish();
	PopActiveSnapshot();
	CommitTransactionCommand();
	pgstat_report_stat(true);

	if (ok)
		ereport(LOG, (errmsg("pg_raft: triggered pg_promote(false) for term %llu",
							 (unsigned long long) term)));

	return ok;
}

bool
pg_raft_action_follow(int leader_node_id,
					  const char *leader_host,
					  const char *self_appname,
					  uint64_t term,
					  char *errbuf,
					  size_t errbuf_len)
{
	char		conninfo[512];
	char		escaped[768];
	char		conf_buf[1024];

	if (leader_host == NULL || leader_host[0] == '\0')
	{
		set_err(errbuf, errbuf_len, "leader host is empty");
		return false;
	}

	if (!pg_raft_format_conninfo(pg_raft_replication_conninfo,
								 leader_host,
								 self_appname,
								 conninfo,
								 sizeof(conninfo)))
	{
		set_err(errbuf, errbuf_len, "failed to format replication_conninfo template");
		return false;
	}

	if (!escape_pg_conf_value(conninfo, escaped, sizeof(escaped)))
	{
		set_err(errbuf, errbuf_len, "escaped primary_conninfo too long");
		return false;
	}

	snprintf(conf_buf, sizeof(conf_buf),
			 "# Managed by pg_raft (following node %d at %s, term %llu)\n"
			 "primary_conninfo = '%s'\n"
			 "recovery_target_timeline = 'latest'\n",
			 leader_node_id,
			 leader_host,
			 (unsigned long long) term,
			 escaped);

	if (!pg_raft_write_managed_conf(conf_buf, true, errbuf, errbuf_len))
		return false;

	ereport(LOG,
			(errmsg("pg_raft: reconfigured standby to follow node %d (%s) for term %llu",
					leader_node_id, leader_host, (unsigned long long) term)));
	return true;
}
