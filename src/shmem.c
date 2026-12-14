#include "postgres.h"

#include "miscadmin.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"

#include "shmem.h"

#define PG_RAFT_SHMEM_NAME "pg_raft_state"
#define PG_RAFT_LWLOCK_TRANCHE "pg_raft"

static shmem_request_hook_type prev_shmem_request_hook = NULL;
static shmem_startup_hook_type prev_shmem_startup_hook = NULL;
static PgRaftShmem *pg_raft_shmem = NULL;

static Size
pg_raft_shmem_size(void)
{
	return MAXALIGN(sizeof(PgRaftShmem));
}

static void
pg_raft_shmem_request(void)
{
	if (prev_shmem_request_hook != NULL)
		prev_shmem_request_hook();

	RequestAddinShmemSpace(pg_raft_shmem_size());
	RequestNamedLWLockTranche(PG_RAFT_LWLOCK_TRANCHE, 1);
}

static void
pg_raft_shmem_startup(void)
{
	bool		found = false;

	if (prev_shmem_startup_hook != NULL)
		prev_shmem_startup_hook();

	LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);

	pg_raft_shmem = ShmemInitStruct(PG_RAFT_SHMEM_NAME,
									pg_raft_shmem_size(),
									&found);
	if (!found)
	{
		memset(pg_raft_shmem, 0, sizeof(PgRaftShmem));
		pg_raft_shmem->lock = &(GetNamedLWLockTranche(PG_RAFT_LWLOCK_TRANCHE))[0].lock;
	}

	LWLockRelease(AddinShmemInitLock);
}

void
pg_raft_shmem_register_hooks(void)
{
	prev_shmem_request_hook = shmem_request_hook;
	shmem_request_hook = pg_raft_shmem_request;

	prev_shmem_startup_hook = shmem_startup_hook;
	shmem_startup_hook = pg_raft_shmem_startup;
}

PgRaftShmem *
pg_raft_shmem_get(void)
{
	return pg_raft_shmem;
}

void
pg_raft_shmem_init_peers(int self_id, const PgRaftPeerConfig *peers, int count)
{
	if (pg_raft_shmem == NULL)
		return;

	if (count > PG_RAFT_MAX_PEERS)
		count = PG_RAFT_MAX_PEERS;

	LWLockAcquire(pg_raft_shmem->lock, LW_EXCLUSIVE);

	pg_raft_shmem->self_id = self_id;
	pg_raft_shmem->peer_count = count;
	pg_raft_shmem->state.node_id = self_id;
	pg_raft_shmem->state.role = PG_RAFT_ROLE_FOLLOWER;

	for (int i = 0; i < count; i++)
	{
		PgRaftPeerStatus *st = &pg_raft_shmem->peers[i];

		memset(st, 0, sizeof(*st));
		st->node_id = peers[i].node_id;
		strlcpy(st->host, peers[i].host, sizeof(st->host));
		st->port = peers[i].port;
		st->is_self = (peers[i].node_id == self_id);
		st->connected = st->is_self;
		st->last_seen = 0;
	}

	LWLockRelease(pg_raft_shmem->lock);
}

void
pg_raft_shmem_update_peer(int node_id,
						  bool connected,
						  bool update_last_seen,
						  TimestampTz last_seen,
						  bool inc_tx,
						  bool inc_rx)
{
	if (pg_raft_shmem == NULL)
		return;

	LWLockAcquire(pg_raft_shmem->lock, LW_EXCLUSIVE);

	for (int i = 0; i < pg_raft_shmem->peer_count; i++)
	{
		PgRaftPeerStatus *st = &pg_raft_shmem->peers[i];

		if (st->node_id != node_id)
			continue;

		st->connected = connected;
		if (update_last_seen)
			st->last_seen = last_seen;
		if (inc_tx)
			st->tx_frames++;
		if (inc_rx)
			st->rx_frames++;
		break;
	}

	LWLockRelease(pg_raft_shmem->lock);
}

void
pg_raft_shmem_set_state(const PgRaftNodeState *state)
{
	if (pg_raft_shmem == NULL || state == NULL)
		return;

	LWLockAcquire(pg_raft_shmem->lock, LW_EXCLUSIVE);
	pg_raft_shmem->state = *state;
	LWLockRelease(pg_raft_shmem->lock);
}

bool
pg_raft_shmem_get_state(PgRaftNodeState *out_state)
{
	if (pg_raft_shmem == NULL || out_state == NULL)
		return false;

	LWLockAcquire(pg_raft_shmem->lock, LW_SHARED);
	*out_state = pg_raft_shmem->state;
	LWLockRelease(pg_raft_shmem->lock);
	return true;
}
