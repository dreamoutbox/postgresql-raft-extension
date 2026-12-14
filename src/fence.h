#ifndef PG_RAFT_FENCE_H
#define PG_RAFT_FENCE_H

#include <stdbool.h>
#include <stddef.h>

/* Fencing strategy when a primary loses Raft leadership or quorum lease. */
typedef enum PgRaftFenceMode
{
	PG_RAFT_FENCE_SHUTDOWN = 0,
	PG_RAFT_FENCE_READ_ONLY = 1
} PgRaftFenceMode;

/*
 * Fence this PostgreSQL primary according to pg_raft.fence_mode so it cannot
 * accept split-brain writes.
 *
 * Params:
 *   mode       - shutdown (fast SIGINT to postmaster) or read_only.
 *   reason     - human-readable explanation logged and recorded.
 *   errbuf     - receives error details on failure.
 *   errbuf_len - byte capacity of errbuf.
 *
 * Returns true if the fencing action was issued cleanly.
 */
bool		pg_raft_fence_primary(PgRaftFenceMode mode,
								  const char *reason,
								  char *errbuf,
								  size_t errbuf_len);

#endif /* PG_RAFT_FENCE_H */
