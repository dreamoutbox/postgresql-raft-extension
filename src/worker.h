#ifndef PG_RAFT_WORKER_H
#define PG_RAFT_WORKER_H

#include "postgres.h"

/*
 * Register the pg_raft background worker during _PG_init().
 */
void		pg_raft_register_worker(void);

/*
 * Background worker entry point (exported via PGDLLEXPORT).
 *
 * Params:
 *   main_arg - unused Datum argument passed by BackgroundWorker framework.
 */
PGDLLEXPORT pg_noreturn void pg_raft_worker_main(Datum main_arg);

#endif /* PG_RAFT_WORKER_H */
