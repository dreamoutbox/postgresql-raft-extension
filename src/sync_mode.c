#include "sync_mode.h"

#include <stdio.h>
#include <string.h>

bool
pg_raft_format_sync_standby_names(int self_id,
								  const PgRaftPeerConfig *peers,
								  int peer_count,
								  char *out_buf,
								  size_t out_cap)
{
	int			sync_required;
	int			remote_count = 0;
	int			written;
	size_t		pos;

	if (peers == NULL || out_buf == NULL || out_cap == 0)
		return false;

	/* Quorum needs (peer_count / 2) + 1 total nodes including primary -> (peer_count / 2) standbys. */
	sync_required = peer_count / 2;
	if (sync_required <= 0)
	{
		out_buf[0] = '\0';
		return true;
	}

	written = snprintf(out_buf, out_cap, "ANY %d (", sync_required);
	if (written < 0 || (size_t) written >= out_cap)
		return false;
	pos = (size_t) written;

	for (int i = 0; i < peer_count; i++)
	{
		int			n;

		if (peers[i].node_id == self_id)
			continue;

		n = snprintf(out_buf + pos, out_cap - pos, "%s%s",
					 (remote_count > 0) ? ", " : "",
					 peers[i].host);
		if (n < 0 || pos + (size_t) n >= out_cap)
			return false;
		pos += (size_t) n;
		remote_count++;
	}

	if (remote_count == 0)
	{
		out_buf[0] = '\0';
		return true;
	}

	if (pos + 2 > out_cap)
		return false;

	out_buf[pos++] = ')';
	out_buf[pos] = '\0';
	return true;
}
