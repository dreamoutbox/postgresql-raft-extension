#ifndef PG_RAFT_PG_ACTIONS_H
#define PG_RAFT_PG_ACTIONS_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "peer_config.h"
#include "sync_mode.h"

/*
 * Write primary-mode pg_raft.conf (setting synchronous_standby_names according
 * to sync_mode) and optionally signal postmaster with SIGHUP.
 */
bool		pg_raft_action_configure_primary(int self_id,
											 const PgRaftPeerConfig *peers,
											 int peer_count,
											 PgRaftSyncMode sync_mode,
											 uint64_t term,
											 bool reload_postmaster,
											 char *errbuf,
											 size_t errbuf_len);

/*
 * Trigger PostgreSQL standby promotion via SPI (`SELECT pg_promote(false)`).
 * Also writes primary-mode pg_raft.conf (including synchronous_standby_names
 * when sync_mode == PG_RAFT_SYNC_QUORUM) before promotion.
 *
 * Returns true if pg_promote() was invoked without error.
 */
bool		pg_raft_action_promote(int self_id,
								   const PgRaftPeerConfig *peers,
								   int peer_count,
								   PgRaftSyncMode sync_mode,
								   uint64_t term,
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
