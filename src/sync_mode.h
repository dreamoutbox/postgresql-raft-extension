#ifndef PG_RAFT_SYNC_MODE_H
#define PG_RAFT_SYNC_MODE_H

#include <stdbool.h>
#include <stddef.h>

#include "peer_config.h"

/* Synchronous replication durability mode for the Raft primary. */
typedef enum PgRaftSyncMode
{
	PG_RAFT_SYNC_OFF = 0,
	PG_RAFT_SYNC_QUORUM = 1
} PgRaftSyncMode;

/*
 * Build PostgreSQL synchronous_standby_names value for quorum replication,
 * e.g. "ANY 1 (pg2, pg3)" for a 3-node cluster where node 1 is self.
 *
 * Returns true on success, false if fewer than 2 total peers or buffer too small.
 */
bool		pg_raft_format_sync_standby_names(int self_id,
											  const PgRaftPeerConfig *peers,
											  int peer_count,
											  char *out_buf,
											  size_t out_cap);

#endif /* PG_RAFT_SYNC_MODE_H */
