#include "postgres.h"

#include <arpa/inet.h>
#include <errno.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <poll.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/socket.h>
#include <unistd.h>

#include "access/xlog.h"
#include "replication/walreceiver.h"

#include "http.h"
#include "http_route.h"
#include "raft_core.h"

#define PG_RAFT_HTTP_BACKLOG 32
#define PG_RAFT_HTTP_READ_TIMEOUT_MS 20

struct PgRaftHttp
{
	int			listen_fd;
	PgRaftGlue *glue;
};

static bool
set_nonblock(int fd)
{
	int			flags = fcntl(fd, F_GETFL, 0);

	if (flags < 0)
		return false;
	return fcntl(fd, F_SETFL, flags | O_NONBLOCK) == 0;
}

static void
send_http_response(int fd, int status_code, const char *reason, const char *body)
{
	char		resp[1024];
	size_t		body_len = strlen(body);
	int			n;
	size_t		sent = 0;

	n = snprintf(resp, sizeof(resp),
				 "HTTP/1.1 %d %s\r\n"
				 "Content-Type: application/json\r\n"
				 "Content-Length: %zu\r\n"
				 "Connection: close\r\n"
				 "\r\n"
				 "%s",
				 status_code, reason, body_len, body);
	if (n <= 0 || (size_t) n >= sizeof(resp))
		return;

	while (sent < (size_t) n)
	{
		ssize_t		w = send(fd, resp + sent, (size_t) n - sent, MSG_NOSIGNAL);

		if (w <= 0)
			break;
		sent += (size_t) w;
	}
}

static void
serve_client(PgRaftHttp *http, int cfd)
{
	char		req[512];
	ssize_t		n;
	PgRaftHttpRoute route;
	PgRaftCore *core = pg_raft_glue_core(http->glue);
	bool		in_rec = RecoveryInProgress();
	bool		streaming = in_rec && WalRcvStreaming();
	bool		is_healthy_primary = pg_raft_glue_is_healthy_primary(http->glue);
	char		body[384];

	n = recv(cfd, req, sizeof(req) - 1, 0);
	if (n < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
	{
		struct pollfd pfd;

		pfd.fd = cfd;
		pfd.events = POLLIN;
		if (poll(&pfd, 1, PG_RAFT_HTTP_READ_TIMEOUT_MS) > 0)
			n = recv(cfd, req, sizeof(req) - 1, 0);
	}

	if (n <= 0)
		return;

	req[n] = '\0';
	route = pg_raft_http_parse_route(req, (size_t) n);

	snprintf(body, sizeof(body),
			 "{\"role\":\"%s\",\"term\":%llu,\"leader_id\":%d,"
			 "\"in_recovery\":%s,\"streaming\":%s,\"healthy_primary\":%s}\n",
			 pg_raft_role_name(pg_raft_core_role(core)),
			 (unsigned long long) pg_raft_core_term(core),
			 pg_raft_core_leader_id(core),
			 in_rec ? "true" : "false",
			 streaming ? "true" : "false",
			 is_healthy_primary ? "true" : "false");

	switch (route)
	{
		case PG_RAFT_HTTP_ROUTE_PRIMARY:
			if (is_healthy_primary)
				send_http_response(cfd, 200, "OK", body);
			else
				send_http_response(cfd, 503, "Service Unavailable", body);
			break;

		case PG_RAFT_HTTP_ROUTE_REPLICA:
			if (streaming)
				send_http_response(cfd, 200, "OK", body);
			else
				send_http_response(cfd, 503, "Service Unavailable", body);
			break;

		case PG_RAFT_HTTP_ROUTE_HEALTH:
			send_http_response(cfd, 200, "OK", body);
			break;

		case PG_RAFT_HTTP_ROUTE_NOT_FOUND:
			send_http_response(cfd, 404, "Not Found", "{\"error\":\"not_found\"}\n");
			break;

		case PG_RAFT_HTTP_ROUTE_INVALID:
		default:
			send_http_response(cfd, 400, "Bad Request", "{\"error\":\"bad_request\"}\n");
			break;
	}
}

PgRaftHttp *
pg_raft_http_create(int port, PgRaftGlue *glue)
{
	PgRaftHttp *http;
	struct sockaddr_in addr;
	int			one = 1;
	int			fd;

	if (port <= 0 || glue == NULL)
		return NULL;

	fd = socket(AF_INET, SOCK_STREAM, 0);
	if (fd < 0)
	{
		ereport(WARNING, (errmsg("pg_raft: http socket() failed: %m")));
		return NULL;
	}

	(void) setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &one, sizeof(one));
	if (!set_nonblock(fd))
	{
		close(fd);
		return NULL;
	}

	memset(&addr, 0, sizeof(addr));
	addr.sin_family = AF_INET;
	addr.sin_addr.s_addr = htonl(INADDR_ANY);
	addr.sin_port = htons((uint16_t) port);

	if (bind(fd, (struct sockaddr *) &addr, sizeof(addr)) < 0)
	{
		ereport(WARNING, (errmsg("pg_raft: http bind(port=%d) failed: %m", port)));
		close(fd);
		return NULL;
	}

	if (listen(fd, PG_RAFT_HTTP_BACKLOG) < 0)
	{
		ereport(WARNING, (errmsg("pg_raft: http listen(port=%d) failed: %m", port)));
		close(fd);
		return NULL;
	}

	http = calloc(1, sizeof(PgRaftHttp));
	if (http == NULL)
	{
		close(fd);
		return NULL;
	}

	http->listen_fd = fd;
	http->glue = glue;
	return http;
}

void
pg_raft_http_destroy(PgRaftHttp *http)
{
	if (http == NULL)
		return;
	if (http->listen_fd >= 0)
	{
		close(http->listen_fd);
		http->listen_fd = -1;
	}
	free(http);
}

int
pg_raft_http_listen_fd(const PgRaftHttp *http)
{
	return (http != NULL) ? http->listen_fd : -1;
}

void
pg_raft_http_handle_readable(PgRaftHttp *http)
{
	if (http == NULL || http->listen_fd < 0)
		return;

	while (true)
	{
		int			cfd = accept(http->listen_fd, NULL, NULL);

		if (cfd < 0)
		{
			if (errno == EAGAIN || errno == EWOULDBLOCK || errno == EINTR)
				break;
			break;
		}

		(void) set_nonblock(cfd);
		serve_client(http, cfd);
		close(cfd);
	}
}
