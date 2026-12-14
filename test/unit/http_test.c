#include <assert.h>
#include <stdio.h>
#include <string.h>

#include "http_route.h"

static PgRaftHttpRoute
parse(const char *s)
{
	return pg_raft_http_parse_route(s, strlen(s));
}

int
main(void)
{
	assert(parse("GET /primary HTTP/1.1\r\nHost: pg1\r\n\r\n") == PG_RAFT_HTTP_ROUTE_PRIMARY);
	assert(parse("OPTIONS /primary HTTP/1.0\r\n\r\n") == PG_RAFT_HTTP_ROUTE_PRIMARY);
	assert(parse("HEAD /primary?foo=1 HTTP/1.1\r\n\r\n") == PG_RAFT_HTTP_ROUTE_PRIMARY);
	assert(parse("GET /replica HTTP/1.1\r\n\r\n") == PG_RAFT_HTTP_ROUTE_REPLICA);
	assert(parse("GET /health HTTP/1.1\r\n\r\n") == PG_RAFT_HTTP_ROUTE_HEALTH);
	assert(parse("GET / HTTP/1.1\r\n\r\n") == PG_RAFT_HTTP_ROUTE_HEALTH);
	assert(parse("GET /unknown HTTP/1.1\r\n\r\n") == PG_RAFT_HTTP_ROUTE_NOT_FOUND);
	assert(parse("POST /primary HTTP/1.1\r\n\r\n") == PG_RAFT_HTTP_ROUTE_INVALID);
	assert(parse("BAD") == PG_RAFT_HTTP_ROUTE_INVALID);

	printf("PASS: http_test\n");
	return 0;
}
