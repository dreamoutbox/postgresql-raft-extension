#include "http_route.h"

#include <stdbool.h>
#include <string.h>

static bool
method_allowed(const char *method, size_t len)
{
	return (len == 3 && memcmp(method, "GET", 3) == 0) ||
		(len == 4 && memcmp(method, "HEAD", 4) == 0) ||
		(len == 7 && memcmp(method, "OPTIONS", 7) == 0);
}

static bool
path_equals(const char *path, size_t len, const char *target)
{
	size_t		tlen = strlen(target);

	return len == tlen && memcmp(path, target, tlen) == 0;
}

PgRaftHttpRoute
pg_raft_http_parse_route(const char *req, size_t req_len)
{
	const char *sp1;
	const char *sp2;
	const char *path;
	const char *qmark;
	size_t		method_len;
	size_t		path_len;

	if (req == NULL || req_len < 10)
		return PG_RAFT_HTTP_ROUTE_INVALID;

	sp1 = memchr(req, ' ', req_len);
	if (sp1 == NULL)
		return PG_RAFT_HTTP_ROUTE_INVALID;

	method_len = (size_t) (sp1 - req);
	if (!method_allowed(req, method_len))
		return PG_RAFT_HTTP_ROUTE_INVALID;

	path = sp1 + 1;
	sp2 = memchr(path, ' ', req_len - (size_t) (path - req));
	if (sp2 == NULL)
		return PG_RAFT_HTTP_ROUTE_INVALID;

	path_len = (size_t) (sp2 - path);
	qmark = memchr(path, '?', path_len);
	if (qmark != NULL)
		path_len = (size_t) (qmark - path);

	if (path_equals(path, path_len, "/primary"))
		return PG_RAFT_HTTP_ROUTE_PRIMARY;
	if (path_equals(path, path_len, "/replica"))
		return PG_RAFT_HTTP_ROUTE_REPLICA;
	if (path_equals(path, path_len, "/health") || path_equals(path, path_len, "/"))
		return PG_RAFT_HTTP_ROUTE_HEALTH;

	return PG_RAFT_HTTP_ROUTE_NOT_FOUND;
}
