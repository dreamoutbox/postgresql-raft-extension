#include "peer_config.h"

#include <ctype.h>
#include <errno.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void
set_err(char *errbuf, size_t errbuf_len, const char *msg)
{
	if (errbuf != NULL && errbuf_len > 0)
		snprintf(errbuf, errbuf_len, "%s", msg);
}

static const char *
skip_ws(const char *p)
{
	while (*p != '\0' && isspace((unsigned char) *p))
		p++;
	return p;
}

/* Parse a strictly positive base-10 integer bounded by [min_val, max_val]. */
static bool
parse_bounded_int(const char *start, size_t len, int min_val, int max_val, int *out)
{
	char		buf[32];
	char	   *endptr = NULL;
	long		val;

	if (len == 0 || len >= sizeof(buf))
		return false;

	for (size_t i = 0; i < len; i++)
	{
		if (!isdigit((unsigned char) start[i]))
			return false;
	}

	memcpy(buf, start, len);
	buf[len] = '\0';

	errno = 0;
	val = strtol(buf, &endptr, 10);
	if (errno != 0 || endptr == buf || *endptr != '\0')
		return false;
	if (val < min_val || val > max_val)
		return false;

	*out = (int) val;
	return true;
}

/* Parse a single "<id>@<host>:<port>" token. */
static bool
parse_one_peer(const char *token, size_t token_len, PgRaftPeerConfig *out,
			   char *errbuf, size_t errbuf_len)
{
	const char *at;
	const char *colon;
	size_t		id_len;
	size_t		host_len;
	size_t		port_len;

	at = memchr(token, '@', token_len);
	if (at == NULL)
	{
		set_err(errbuf, errbuf_len, "peer entry must use <id>@<host>:<port> format");
		return false;
	}

	id_len = (size_t) (at - token);
	if (!parse_bounded_int(token, id_len, 1, PG_RAFT_MAX_NODE_ID, &out->node_id))
	{
		set_err(errbuf, errbuf_len, "peer node id must be an integer between 1 and 1024");
		return false;
	}

	colon = memchr(at + 1, ':', token_len - id_len - 1);
	if (colon == NULL)
	{
		set_err(errbuf, errbuf_len, "peer entry missing :<port>");
		return false;
	}

	host_len = (size_t) (colon - (at + 1));
	if (host_len == 0 || host_len >= PG_RAFT_HOST_MAX)
	{
		set_err(errbuf, errbuf_len, "peer hostname is empty or too long");
		return false;
	}

	for (size_t i = 0; i < host_len; i++)
	{
		unsigned char c = (unsigned char) at[1 + i];

		if (!(isalnum(c) || c == '.' || c == '-' || c == '_'))
		{
			set_err(errbuf, errbuf_len, "peer hostname contains invalid characters");
			return false;
		}
	}

	port_len = (size_t) ((token + token_len) - (colon + 1));
	if (!parse_bounded_int(colon + 1, port_len, PG_RAFT_MIN_PORT, PG_RAFT_MAX_PORT, &out->port))
	{
		set_err(errbuf, errbuf_len, "peer port must be between 1 and 65535");
		return false;
	}

	memcpy(out->host, at + 1, host_len);
	out->host[host_len] = '\0';
	return true;
}

bool
pg_raft_parse_peers(const char *spec,
					PgRaftPeerConfig *out_peers,
					int max_peers,
					int *out_count,
					char *errbuf,
					size_t errbuf_len)
{
	int			seen_ids[PG_RAFT_MAX_PEERS];
	int			count = 0;
	const char *p;

	if (out_count != NULL)
		*out_count = 0;

	if (spec == NULL)
		return true;

	p = skip_ws(spec);
	if (*p == '\0')
		return true;

	while (*p != '\0')
	{
		const char *comma = strchr(p, ',');
		const char *end = (comma != NULL) ? comma : (p + strlen(p));
		PgRaftPeerConfig entry;

		while (end > p && isspace((unsigned char) end[-1]))
			end--;

		if (end == p)
		{
			set_err(errbuf, errbuf_len, "empty peer entry in pg_raft.peers");
			return false;
		}

		if (count >= PG_RAFT_MAX_PEERS || (out_peers != NULL && count >= max_peers))
		{
			set_err(errbuf, errbuf_len, "too many peers in pg_raft.peers");
			return false;
		}

		if (!parse_one_peer(p, (size_t) (end - p), &entry, errbuf, errbuf_len))
			return false;

		for (int i = 0; i < count; i++)
		{
			if (seen_ids[i] == entry.node_id)
			{
				set_err(errbuf, errbuf_len, "duplicate node id in pg_raft.peers");
				return false;
			}
		}

		seen_ids[count] = entry.node_id;
		if (out_peers != NULL)
			out_peers[count] = entry;
		count++;

		if (comma == NULL)
			break;

		p = skip_ws(comma + 1);
		if (*p == '\0')
		{
			set_err(errbuf, errbuf_len, "trailing comma in pg_raft.peers");
			return false;
		}
	}

	if (out_count != NULL)
		*out_count = count;
	return true;
}
