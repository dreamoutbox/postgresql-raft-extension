#include "wal_position.h"

#include <stddef.h>

bool
pg_raft_wal_position_eligible(const PgRaftWalPosition *candidate,
							  const PgRaftWalPosition *voter)
{
	if (candidate == NULL || voter == NULL)
		return true;

	if (candidate->timeline != voter->timeline)
		return candidate->timeline > voter->timeline;

	/* Same timeline: prefer an existing healthy primary over a standby. */
	if (voter->is_primary && !candidate->is_primary)
		return false;

	if (candidate->is_primary && !voter->is_primary)
		return true;

	/* Same timeline and same role: candidate must be at least as caught up. */
	return candidate->lsn >= voter->lsn;
}
