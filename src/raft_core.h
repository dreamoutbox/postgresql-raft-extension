#ifndef PG_RAFT_CORE_H
#define PG_RAFT_CORE_H

#include <stdbool.h>
#include <stddef.h>
#include <stdint.h>

#include "pg_raft.h"
#include "raft_log_entry.h"

#define PG_RAFT_MAX_APPEND_BATCH 16u

/* Raft server role. */
typedef enum PgRaftRole
{
	PG_RAFT_ROLE_FOLLOWER = 0,
	PG_RAFT_ROLE_CANDIDATE = 1,
	PG_RAFT_ROLE_LEADER = 2
} PgRaftRole;

/* RequestVote (and PreVote) RPC arguments. */
typedef struct PgRaftVoteReq
{
	uint64_t	term;
	int32_t		candidate_id;
	uint64_t	last_log_index;
	uint64_t	last_log_term;
	bool		is_prevote;
	bool		is_primary;
	uint32_t	timeline;
	uint64_t	wal_lsn;
} PgRaftVoteReq;

/* RequestVote (and PreVote) RPC reply. */
typedef struct PgRaftVoteResp
{
	uint64_t	term;
	bool		vote_granted;
	bool		is_prevote;
} PgRaftVoteResp;

/* AppendEntries RPC arguments. */
typedef struct PgRaftAppendReq
{
	uint64_t	term;
	int32_t		leader_id;
	uint64_t	prev_log_index;
	uint64_t	prev_log_term;
	uint64_t	leader_commit;
	uint32_t	entry_count;
	PgRaftLogEntry entries[PG_RAFT_MAX_APPEND_BATCH];
} PgRaftAppendReq;

/* AppendEntries RPC reply. */
typedef struct PgRaftAppendResp
{
	uint64_t	term;
	bool		success;
	uint64_t	match_index;
} PgRaftAppendResp;

/* Callbacks bridging Raft core logic to transport, storage, and state machine. */
typedef struct PgRaftCallbacks
{
	void		(*send_vote_req) (int dest_id, const PgRaftVoteReq *req, void *ctx);
	void		(*send_vote_resp) (int dest_id, const PgRaftVoteResp *resp, void *ctx);
	void		(*send_append_req) (int dest_id, const PgRaftAppendReq *req, void *ctx);
	void		(*send_append_resp) (int dest_id, const PgRaftAppendResp *resp, void *ctx);
	bool		(*persist_meta) (uint64_t term, int32_t voted_for, void *ctx);
	bool		(*persist_log) (const PgRaftLogEntry *entries, size_t count, void *ctx);
	void		(*on_apply) (const PgRaftLogEntry *entry, void *ctx);
	void		(*on_state_change) (PgRaftRole role, uint64_t term, int32_t leader_id, void *ctx);
	/* Optional Phase 4 hooks (may be NULL). */
	void		(*fill_vote_req) (PgRaftVoteReq *req, void *ctx);
	bool		(*check_vote_eligibility) (const PgRaftVoteReq *req, void *ctx);
} PgRaftCallbacks;

/* Opaque Raft core state machine. */
typedef struct PgRaftCore PgRaftCore;

/* Return lowercase role name ("follower", "candidate", "leader"). */
const char *pg_raft_role_name(PgRaftRole role);

/*
 * Allocate and initialize a Raft core instance.
 *
 * Params:
 *   self_id             - local node id.
 *   peer_ids            - array of all cluster node ids (including self_id).
 *   peer_count          - number of nodes in peer_ids (1..PG_RAFT_MAX_PEERS).
 *   election_timeout_ms - base election timeout in ms.
 *   heartbeat_ms        - leader heartbeat period in ms.
 *   now_ms              - current monotonic timestamp in ms.
 *   callbacks           - I/O and persistence callbacks.
 *   cb_ctx              - opaque pointer passed to callbacks.
 */
PgRaftCore *pg_raft_core_create(int self_id,
								const int *peer_ids,
								int peer_count,
								int election_timeout_ms,
								int heartbeat_ms,
								int64_t now_ms,
								const PgRaftCallbacks *callbacks,
								void *cb_ctx);

/* Release all memory owned by the Raft core. */
void		pg_raft_core_destroy(PgRaftCore *raft);

/* Restore persisted term, voted_for, and log entries before ticking. */
bool		pg_raft_core_restore(PgRaftCore *raft,
								 uint64_t term,
								 int32_t voted_for,
								 const PgRaftLogEntry *entries,
								 size_t entry_count);

/* Update election and heartbeat timings dynamically (e.g. after SIGHUP). */
void		pg_raft_core_set_timings(PgRaftCore *raft,
									 int election_timeout_ms,
									 int heartbeat_ms);

/* Enable or disable Pre-Vote phase before real elections (Phase 4). */
void		pg_raft_core_set_prevote(PgRaftCore *raft, bool enabled);

/* Override the next election deadline (e.g. bootstrap primary priority). */
void		pg_raft_core_set_election_deadline(PgRaftCore *raft, int64_t deadline_ms);

/* Configure bootstrap priority so an existing primary elects faster than standbys. */
void		pg_raft_core_set_bootstrap_primary(PgRaftCore *raft, bool is_primary, int64_t now_ms);

/* Advance timers (election timeout / leader heartbeats). */
void		pg_raft_core_tick(PgRaftCore *raft, int64_t now_ms);

/* Handle incoming Raft RPCs. */
void		pg_raft_core_handle_vote_req(PgRaftCore *raft, int sender_id,
										 const PgRaftVoteReq *req, int64_t now_ms);
void		pg_raft_core_handle_vote_resp(PgRaftCore *raft, int sender_id,
										  const PgRaftVoteResp *resp, int64_t now_ms);
void		pg_raft_core_handle_append_req(PgRaftCore *raft, int sender_id,
										   const PgRaftAppendReq *req, int64_t now_ms);
void		pg_raft_core_handle_append_resp(PgRaftCore *raft, int sender_id,
											const PgRaftAppendResp *resp, int64_t now_ms);

/*
 * Propose a new log entry on the leader.
 * Returns true if appended and broadcast; false if this node is not leader.
 */
bool		pg_raft_core_propose(PgRaftCore *raft,
								 const uint8_t *data,
								 uint32_t data_len,
								 int64_t now_ms,
								 uint64_t *out_index);

/* Force leader to step down to follower (e.g. lease expiration). */
void		pg_raft_core_step_down(PgRaftCore *raft, int64_t now_ms);

/* Return true if leader has heard from a quorum within lease_ms. */
bool		pg_raft_core_quorum_alive(const PgRaftCore *raft,
									  int64_t now_ms,
									  int64_t lease_ms);

/* Read-only state accessors. */
PgRaftRole	pg_raft_core_role(const PgRaftCore *raft);
uint64_t	pg_raft_core_term(const PgRaftCore *raft);
int32_t		pg_raft_core_voted_for(const PgRaftCore *raft);
int32_t		pg_raft_core_leader_id(const PgRaftCore *raft);
uint64_t	pg_raft_core_commit_index(const PgRaftCore *raft);
uint64_t	pg_raft_core_last_log_index(const PgRaftCore *raft);
uint64_t	pg_raft_core_last_log_term(const PgRaftCore *raft);
int64_t		pg_raft_core_last_leader_contact_ms(const PgRaftCore *raft);

#endif /* PG_RAFT_CORE_H */
