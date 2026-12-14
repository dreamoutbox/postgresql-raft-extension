#include "postgres.h"

#include "fmgr.h"
#include "miscadmin.h"
#include "utils/builtins.h"

#include "guc.h"
#include "pg_raft.h"
#include "worker.h"

PG_MODULE_MAGIC;

void		_PG_init(void);

PG_FUNCTION_INFO_V1(pg_raft_version);

void
_PG_init(void)
{
	pg_raft_register_gucs();

	if (!process_shared_preload_libraries_in_progress)
		return;

	pg_raft_register_worker();
}

/*
 * Return the compiled pg_raft extension version string.
 */
Datum
pg_raft_version(PG_FUNCTION_ARGS)
{
	PG_RETURN_TEXT_P(cstring_to_text(PG_RAFT_VERSION_STR));
}
