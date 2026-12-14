#ifndef PG_RAFT_HTTP_ROUTE_H
#define PG_RAFT_HTTP_ROUTE_H

#include <stddef.h>

/* Supported HTTP health-check endpoints served by the pg_raft worker. */
typedef enum PgRaftHttpRoute
{
	PG_RAFT_HTTP_ROUTE_INVALID = 0,
	PG_RAFT_HTTP_ROUTE_PRIMARY,
	PG_RAFT_HTTP_ROUTE_REPLICA,
	PG_RAFT_HTTP_ROUTE_HEALTH,
	PG_RAFT_HTTP_ROUTE_NOT_FOUND
} PgRaftHttpRoute;

/*
 * Parse the request line of an incoming HTTP/1.x request buffer and classify
 * its target route. Accepts GET, HEAD, and OPTIONS methods (used by HAProxy).
 */
PgRaftHttpRoute pg_raft_http_parse_route(const char *req, size_t req_len);

#endif /* PG_RAFT_HTTP_ROUTE_H */
