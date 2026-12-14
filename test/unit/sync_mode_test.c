#include <assert.h>
#include <stdio.h>
#include <string.h>

#include "sync_mode.h"

int
main(void)
{
	PgRaftPeerConfig peers3[3] = {
		{1, "pg1", 7400},
		{2, "pg2", 7400},
		{3, "pg3", 7400}
	};
	PgRaftPeerConfig peers5[5] = {
		{1, "pg1", 7400},
		{2, "pg2", 7400},
		{3, "pg3", 7400},
		{4, "pg4", 7400},
		{5, "pg5", 7400}
	};
	char		buf[256];

	assert(pg_raft_format_sync_standby_names(1, peers3, 3, buf, sizeof(buf)));
	assert(strcmp(buf, "ANY 1 (pg2, pg3)") == 0);

	assert(pg_raft_format_sync_standby_names(2, peers3, 3, buf, sizeof(buf)));
	assert(strcmp(buf, "ANY 1 (pg1, pg3)") == 0);

	assert(pg_raft_format_sync_standby_names(3, peers5, 5, buf, sizeof(buf)));
	assert(strcmp(buf, "ANY 2 (pg1, pg2, pg4, pg5)") == 0);

	/* Single-node cluster yields empty standby list. */
	assert(pg_raft_format_sync_standby_names(1, peers3, 1, buf, sizeof(buf)));
	assert(strcmp(buf, "") == 0);

	/* Too-small buffer rejected cleanly. */
	assert(!pg_raft_format_sync_standby_names(1, peers3, 3, buf, 5));

	printf("PASS: sync_mode_test\n");
	return 0;
}
