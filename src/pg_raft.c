#include "postgres.h"

#include "fmgr.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "storage/lwlock.h"
#include "utils/builtins.h"
#include "utils/timestamp.h"

#include "guc.h"
#include "pg_raft.h"
#include "raft_core.h"
#include "shmem.h"
#include "worker.h"

PG_MODULE_MAGIC;

void		_PG_init(void);

PG_FUNCTION_INFO_V1(pg_raft_version);
PG_FUNCTION_INFO_V1(pg_raft_peers);
PG_FUNCTION_INFO_V1(pg_raft_status);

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

/*
 * Return a single-row snapshot of this node's Raft consensus status.
 */
Datum
pg_raft_status(PG_FUNCTION_ARGS)
{
	TupleDesc	tupdesc;
	PgRaftNodeState state;
	Datum		values[10];
	bool		nulls[10];

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		ereport(ERROR, (errmsg("pg_raft_status must return a composite row")));

	if (!pg_raft_shmem_get_state(&state))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("pg_raft must be loaded via shared_preload_libraries")));

	memset(nulls, 0, sizeof(nulls));
	values[0] = Int32GetDatum(state.node_id);
	values[1] = CStringGetTextDatum(pg_raft_role_name(state.role));
	values[2] = Int64GetDatum((int64) state.term);
	values[3] = Int32GetDatum(state.voted_for);
	values[4] = Int32GetDatum(state.leader_id);
	values[5] = Int64GetDatum((int64) state.commit_index);
	values[6] = Int64GetDatum((int64) state.last_log_index);
	values[7] = Int64GetDatum((int64) state.last_log_term);
	values[8] = CStringGetTextDatum(state.last_action);
	values[9] = CStringGetTextDatum(state.last_error);

	PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls)));
}
