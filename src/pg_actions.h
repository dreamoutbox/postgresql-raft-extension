#ifndef PG_RAFT_PG_ACTIONS_H
#define PG_RAFT_PG_ACTIONS_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

/*
 * Trigger PostgreSQL standby promotion via SPI (`SELECT pg_promote(false)`).
 * Also clears standby-specific lines from pg_raft.conf so the promoted primary
 * holds clean config.
 *
 * Returns true if pg_promote() was invoked without error.
 */
bool		pg_raft_action_promote(uint64_t term,
								   char *errbuf,
								   size_t errbuf_len);

/*
 * Point this standby at a new upstream primary by atomically writing
 * primary_conninfo and recovery_target_timeline='latest' into pg_raft.conf
 * (next to ConfigFileName) and signalling the postmaster with SIGHUP.
 */
bool		pg_raft_action_follow(int leader_node_id,
								  const char *leader_host,
								  const char *self_appname,
								  uint64_t term,
								  char *errbuf,
								  size_t errbuf_len);

/*
 * Atomically write arbitrary managed settings to <config_dir>/pg_raft.conf and
 * signal postmaster with SIGHUP.
 */
bool		pg_raft_write_managed_conf(const char *content,
									   bool reload_postmaster,
									   char *errbuf,
									   size_t errbuf_len);

#endif /* PG_RAFT_PG_ACTIONS_H */
