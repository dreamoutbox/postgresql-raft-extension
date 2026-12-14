#ifndef PG_RAFT_SHMEM_H
#define PG_RAFT_SHMEM_H

#include "postgres.h"

#include "datatype/timestamp.h"
#include "storage/lwlock.h"

#include "peer_config.h"
#include "pg_raft.h"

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

/* Shared-memory state shared between the pg_raft worker and SQL backends. */
typedef struct PgRaftShmem
{
	LWLock	   *lock;
	int			self_id;
	int			peer_count;
	PgRaftPeerStatus peers[PG_RAFT_MAX_PEERS];
} PgRaftShmem;

/* Register shmem_request_hook and shmem_startup_hook during _PG_init(). */
void		pg_raft_shmem_register_hooks(void);

/* Return pointer to initialized shared memory, or NULL if not loaded via shared_preload_libraries. */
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

#endif /* PG_RAFT_SHMEM_H */
