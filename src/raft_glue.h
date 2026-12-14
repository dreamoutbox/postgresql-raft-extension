#ifndef PG_RAFT_GLUE_H
#define PG_RAFT_GLUE_H

#include <stdbool.h>
#include <stdint.h>

#include "frame.h"
#include "peer_config.h"
#include "raft_core.h"
#include "transport.h"

/* Opaque bridge owning PgRaftCore and coordinating transport, storage, and shmem. */
typedef struct PgRaftGlue PgRaftGlue;

/*
 * Create and initialize the Raft glue layer, loading durable state from state_dir.
 */
PgRaftGlue *pg_raft_glue_create(int self_id,
								const PgRaftPeerConfig *peers,
								int peer_count,
								const char *state_dir,
								int election_timeout_ms,
								int heartbeat_ms);

/* Attach the transport handle used to send outbound Raft RPC frames. */
void		pg_raft_glue_set_transport(PgRaftGlue *glue, PgRaftTransport *transport);

/* Destroy the glue and its underlying Raft core. */
void		pg_raft_glue_destroy(PgRaftGlue *glue);

/* Transport frame callback dispatching incoming Raft RPC frames. */
void		pg_raft_glue_on_frame(int sender_id,
								  const PgRaftFrameHeader *hdr,
								  const uint8_t *payload,
								  void *ctx);

/* Drive periodic Raft timers and status.json / shmem refresh. */
void		pg_raft_glue_tick(PgRaftGlue *glue, int64_t now_ms);

/* Reload dynamic timing GUCs into Raft core. */
void		pg_raft_glue_reload_timings(PgRaftGlue *glue,
										int election_timeout_ms,
										int heartbeat_ms);

/* Access underlying Raft core (used by Phase 4/5/6 modules). */
PgRaftCore *pg_raft_glue_core(PgRaftGlue *glue);

/* Record human-readable action/error into shmem and status.json. */
void		pg_raft_glue_set_action(PgRaftGlue *glue, const char *action, const char *err);

/* Immediately flush current state to shmem and status.json. */
void		pg_raft_glue_publish_status(PgRaftGlue *glue, int64_t now_ms);

/*
 * Return true iff this node is the active Raft leader with a valid quorum
 * lease, has committed its PRIMARY entry, is promoted (!RecoveryInProgress),
 * and is not fenced.
 */
bool		pg_raft_glue_is_healthy_primary(const PgRaftGlue *glue);

#endif /* PG_RAFT_GLUE_H */
