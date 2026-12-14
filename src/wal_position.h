#ifndef PG_RAFT_WAL_POSITION_H
#define PG_RAFT_WAL_POSITION_H

#include <stdbool.h>
#include <stdint.h>

/* Snapshot of a PostgreSQL node's WAL position used for vote eligibility. */
typedef struct PgRaftWalPosition
{
	bool		is_primary;
	uint32_t	timeline;
	uint64_t	lsn;
} PgRaftWalPosition;

/*
 * Return true if a candidate at `candidate` WAL position is at least as
 * up-to-date as a voter at `voter` WAL position.
 *
 * Rules:
 *   1. Higher timeline always wins (newer primary generation).
 *   2. Lower timeline always loses (stale old primary or un-rewound standby).
 *   3. On the same timeline:
 *      - An existing primary is preferred over a standby.
 *      - Between peers of the same primary/standby role, candidate.lsn >= voter.lsn.
 */
bool		pg_raft_wal_position_eligible(const PgRaftWalPosition *candidate,
										  const PgRaftWalPosition *voter);

#endif /* PG_RAFT_WAL_POSITION_H */
