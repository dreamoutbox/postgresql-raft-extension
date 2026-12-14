#ifndef PG_RAFT_HTTP_H
#define PG_RAFT_HTTP_H

#include "raft_glue.h"

/* Opaque minimal non-blocking HTTP health responder. */
typedef struct PgRaftHttp PgRaftHttp;

/*
 * Bind and listen on 0.0.0.0:port for HAProxy/operator HTTP health checks.
 * Returns NULL if port <= 0 or bind fails.
 */
PgRaftHttp *pg_raft_http_create(int port, PgRaftGlue *glue);

/* Close listener socket and free resources. */
void		pg_raft_http_destroy(PgRaftHttp *http);

/* Return listening file descriptor for WaitEventSet registration, or -1. */
int			pg_raft_http_listen_fd(const PgRaftHttp *http);

/* Accept and answer all pending HTTP health-check connections. */
void		pg_raft_http_handle_readable(PgRaftHttp *http);

#endif /* PG_RAFT_HTTP_H */
