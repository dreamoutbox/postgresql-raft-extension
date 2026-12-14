#ifndef PG_RAFT_SHMEM_H
#define PG_RAFT_SHMEM_H

#include "postgres.h"

#include "datatype/timestamp.h"
#include "storage/lwlock.h"

#include "peer_config.h"
#include "pg_raft.h"
#include "raft_core.h"

#define PG_RAFT_MSG_MAX 128

/* Shared-memory snapshot of one cluster peer's connectivity and traffic. */
typedef struct PgRaftPeerStatus
{
	int			node_id;
	char		host[PG_RAFT_HOST_MAX];
	int			port;
	bool		is_self;
	bool		connected;
	TimestampTz last_seen;
	uint64		tx_frames;
	uint64		rx_frames;
} PgRaftPeerStatus;

/* Shared-memory snapshot of local Raft consensus state. */
typedef struct PgRaftNodeState
{
	int32		node_id;
	PgRaftRole	role;
	uint64		term;
	int32		voted_for;
	int32		leader_id;
	uint64		commit_index;
	uint64		last_log_index;
	uint64		last_log_term;
	bool		in_recovery;
	char		last_action[PG_RAFT_MSG_MAX];
	char		last_error[PG_RAFT_MSG_MAX];
} PgRaftNodeState;

/* Shared-memory state shared between the pg_raft worker and SQL backends. */
typedef struct PgRaftShmem
{
	LWLock	   *lock;
	int			self_id;
	int			peer_count;
	PgRaftPeerStatus peers[PG_RAFT_MAX_PEERS];
	PgRaftNodeState state;
} PgRaftShmem;

/* Register shmem_request_hook and shmem_startup_hook during _PG_init(). */
void		pg_raft_shmem_register_hooks(void);

/* Return pointer to initialized shared memory, or NULL if not preloaded. */
PgRaftShmem *pg_raft_shmem_get(void);

/* Populate the peer roster in shared memory at worker startup. */
void		pg_raft_shmem_init_peers(int self_id, const PgRaftPeerConfig *peers, int count);

/* Update a peer's connection flag, optional last_seen timestamp, and frame counters. */
void		pg_raft_shmem_update_peer(int node_id,
									  bool connected,
									  bool update_last_seen,
									  TimestampTz last_seen,
									  bool inc_tx,
									  bool inc_rx);

/* Publish current Raft node state into shared memory. */
void		pg_raft_shmem_set_state(const PgRaftNodeState *state);

/* Copy current Raft node state out of shared memory. */
bool		pg_raft_shmem_get_state(PgRaftNodeState *out_state);

#endif /* PG_RAFT_SHMEM_H */
