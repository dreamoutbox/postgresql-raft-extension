#include <assert.h>
#include <stdio.h>
#include <string.h>

#include "raft_cmd.h"

int
main(void)
{
	PgRaftCommand in_cmd = {PG_RAFT_CMD_SET_PRIMARY, 2, 17};
	PgRaftCommand out_cmd;
	uint8_t		buf[64];
	size_t		len = 0;
	char		conninfo[256];

	assert(pg_raft_cmd_encode(&in_cmd, buf, sizeof(buf), &len));
	assert(len == PG_RAFT_CMD_WIRE_SIZE);

	assert(pg_raft_cmd_decode(buf, len, &out_cmd));
	assert(out_cmd.type == PG_RAFT_CMD_SET_PRIMARY);
	assert(out_cmd.primary_node_id == 2);
	assert(out_cmd.term == 17);

	/* Corrupt magic rejected. */
	buf[0] ^= 0xFFu;
	assert(!pg_raft_cmd_decode(buf, len, &out_cmd));

	/* Truncated payload rejected. */
	buf[0] ^= 0xFFu;
	assert(!pg_raft_cmd_decode(buf, len - 1, &out_cmd));

	/* Template formatting with {host} and {appname}. */
	assert(pg_raft_format_conninfo(
								   "host={host} port=5432 user=postgres application_name={appname}",
								   "pg2", "pg3", conninfo, sizeof(conninfo)));
	assert(strcmp(conninfo, "host=pg2 port=5432 user=postgres application_name=pg3") == 0);

	/* Buffer overflow rejected cleanly. */
	assert(!pg_raft_format_conninfo("host={host}", "pg2", "pg3", conninfo, 4));

	printf("PASS: raft_cmd_test\n");
	return 0;
}
