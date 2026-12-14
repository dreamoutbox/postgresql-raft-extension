#include <assert.h>
#include <stdio.h>

#include "wal_position.h"

int
main(void)
{
	PgRaftWalPosition primary_t1 = {true, 1, 0x1000};
	PgRaftWalPosition standby_t1_ahead = {false, 1, 0x2000};
	PgRaftWalPosition standby_t1_behind = {false, 1, 0x0500};
	PgRaftWalPosition standby_t2_low = {false, 2, 0x0100};
	PgRaftWalPosition primary_t2 = {true, 2, 0x0200};

	/* Higher timeline always beats lower timeline, regardless of LSN or primary flag. */
	assert(pg_raft_wal_position_eligible(&standby_t2_low, &primary_t1));
	assert(!pg_raft_wal_position_eligible(&primary_t1, &standby_t2_low));
	assert(!pg_raft_wal_position_eligible(&primary_t1, &primary_t2));

	/* Same timeline: existing primary is preferred over standbys. */
	assert(pg_raft_wal_position_eligible(&primary_t1, &standby_t1_behind));
	assert(pg_raft_wal_position_eligible(&primary_t1, &standby_t1_ahead));
	assert(!pg_raft_wal_position_eligible(&standby_t1_ahead, &primary_t1));
	assert(!pg_raft_wal_position_eligible(&standby_t1_behind, &primary_t1));

	/* Same timeline, both standbys: candidate must be >= voter LSN. */
	assert(pg_raft_wal_position_eligible(&standby_t1_ahead, &standby_t1_behind));
	assert(pg_raft_wal_position_eligible(&standby_t1_ahead, &standby_t1_ahead));
	assert(!pg_raft_wal_position_eligible(&standby_t1_behind, &standby_t1_ahead));

	printf("PASS: wal_position_test\n");
	return 0;
}
