#include "postgres.h"

#include "fmgr.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "storage/lwlock.h"
#include "utils/builtins.h"
#include "utils/timestamp.h"

#include "guc.h"
#include "pg_raft.h"
#include "shmem.h"
#include "worker.h"

PG_MODULE_MAGIC;

void		_PG_init(void);

PG_FUNCTION_INFO_V1(pg_raft_version);
PG_FUNCTION_INFO_V1(pg_raft_peers);

void
_PG_init(void)
{
	pg_raft_register_gucs();

	if (!process_shared_preload_libraries_in_progress)
		return;

	pg_raft_shmem_register_hooks();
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

/*
 * Return one row per configured cluster peer with its connectivity status.
 */
Datum
pg_raft_peers(PG_FUNCTION_ARGS)
{
	ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	PgRaftShmem *shmem = pg_raft_shmem_get();
	PgRaftPeerStatus snapshot[PG_RAFT_MAX_PEERS];
	int			count = 0;

	InitMaterializedSRF(fcinfo, 0);

	if (shmem == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("pg_raft must be loaded via shared_preload_libraries")));

	LWLockAcquire(shmem->lock, LW_SHARED);
	count = shmem->peer_count;
	if (count > PG_RAFT_MAX_PEERS)
		count = PG_RAFT_MAX_PEERS;
	memcpy(snapshot, shmem->peers, sizeof(PgRaftPeerStatus) * (size_t) count);
	LWLockRelease(shmem->lock);

	for (int i = 0; i < count; i++)
	{
		Datum		values[6];
		bool		nulls[6];

		memset(nulls, 0, sizeof(nulls));
		values[0] = Int32GetDatum(snapshot[i].node_id);
		values[1] = CStringGetTextDatum(snapshot[i].host);
		values[2] = Int32GetDatum(snapshot[i].port);
		values[3] = BoolGetDatum(snapshot[i].is_self);
		values[4] = BoolGetDatum(snapshot[i].connected);

		if (snapshot[i].last_seen == 0)
			nulls[5] = true;
		else
			values[5] = TimestampTzGetDatum(snapshot[i].last_seen);

		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
	}

	return (Datum) 0;
}
