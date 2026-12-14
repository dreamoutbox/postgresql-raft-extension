#ifndef PG_RAFT_PEER_CONFIG_H
#define PG_RAFT_PEER_CONFIG_H

#include <stdbool.h>
#include <stddef.h>

#include "pg_raft.h"

/* Single parsed peer entry from pg_raft.peers ("<id>@<host>:<port>"). */
typedef struct PgRaftPeerConfig
{
	int			node_id;
	char		host[PG_RAFT_HOST_MAX];
	int			port;
} PgRaftPeerConfig;

/*
 * Parse a comma-separated peer specification ("1@pg1:7400,2@pg2:7400,...").
 *
 * Params:
 *   spec       - raw GUC string (empty string yields 0 peers and returns true).
 *   out_peers  - destination array of at least max_peers elements (may be NULL
 *                when only validating syntax).
 *   max_peers  - capacity of out_peers.
 *   out_count  - receives number of parsed peers (may be NULL).
 *   errbuf     - receives human-readable error on failure (may be NULL).
 *   errbuf_len - byte size of errbuf.
 *
 * Returns true if valid, false otherwise.
 *
 * Example:
 *   PgRaftPeerConfig peers[PG_RAFT_MAX_PEERS];
 *   int count = 0;
 *   pg_raft_parse_peers("1@pg1:7400,2@pg2:7400", peers, PG_RAFT_MAX_PEERS,
 *                       &count, err, sizeof(err));
 */
bool		pg_raft_parse_peers(const char *spec,
								PgRaftPeerConfig *out_peers,
								int max_peers,
								int *out_count,
								char *errbuf,
								size_t errbuf_len);

#endif /* PG_RAFT_PEER_CONFIG_H */
