#include "raft_core.h"

#include <stdlib.h>
#include <string.h>
#include <unistd.h>

typedef struct PgRaftPeerState
{
	int			node_id;
	bool		vote_granted;
	bool		prevote_granted;
	uint64_t	next_index;
	uint64_t	match_index;
	int64_t		last_ack_ms;
} PgRaftPeerState;

struct PgRaftCore
{
	int			self_id;
	int			peer_count;
	PgRaftPeerState peers[PG_RAFT_MAX_PEERS];

	PgRaftRole	role;
	uint64_t	current_term;
	int32_t		voted_for;
	int32_t		leader_id;

	PgRaftLogEntry *log;
	size_t		log_len;
	size_t		log_cap;
	uint64_t	commit_index;
	uint64_t	last_applied;

	int			election_timeout_ms;
	int			heartbeat_ms;
	int64_t		election_deadline_ms;
	int64_t		last_heartbeat_ms;
	int64_t		last_leader_contact_ms;
	uint64_t	rng_state;

	bool		prevote_enabled;
	bool		in_prevote;
	bool		bootstrap_primary;

	PgRaftCallbacks cb;
	void	   *cb_ctx;
};

const char *
pg_raft_role_name(PgRaftRole role)
{
	switch (role)
	{
		case PG_RAFT_ROLE_FOLLOWER:
			return "follower";
		case PG_RAFT_ROLE_CANDIDATE:
			return "candidate";
		case PG_RAFT_ROLE_LEADER:
			return "leader";
		default:
			return "unknown";
	}
}

static uint64_t
next_rand(PgRaftCore *raft)
{
	uint64_t	x = raft->rng_state;

	if (x == 0)
		x = 0x9E3779B97F4A7C15ULL;
	x ^= x << 13;
	x ^= x >> 7;
	x ^= x << 17;
	raft->rng_state = x;
	return x;
}

static void
reset_election_deadline(PgRaftCore *raft, int64_t now_ms)
{
	int64_t		base = raft->election_timeout_ms;
	int64_t		jitter;

	if (raft->bootstrap_primary && raft->leader_id == 0)
	{
		base = base / 3;
		if (base < 150)
			base = 150;
	}
	else if (!raft->bootstrap_primary && raft->current_term == 0 && raft->leader_id == 0)
	{
		base = base * 2;
	}

	jitter = (base > 1) ? (int64_t) (next_rand(raft) % (uint64_t) base) : 0;
	raft->election_deadline_ms = now_ms + base + jitter;
}

static int
quorum_size(const PgRaftCore *raft)
{
	return (raft->peer_count / 2) + 1;
}

static int
find_peer_index(const PgRaftCore *raft, int node_id)
{
	for (int i = 0; i < raft->peer_count; i++)
	{
		if (raft->peers[i].node_id == node_id)
			return i;
	}
	return -1;
}

static uint64_t
log_last_index(const PgRaftCore *raft)
{
	return (uint64_t) raft->log_len;
}

static uint64_t
log_term_at(const PgRaftCore *raft, uint64_t index)
{
	if (index == 0 || index > (uint64_t) raft->log_len)
		return 0;
	return raft->log[index - 1].term;
}

static uint64_t
log_last_term(const PgRaftCore *raft)
{
	return log_term_at(raft, log_last_index(raft));
}

static bool
log_ensure_capacity(PgRaftCore *raft, size_t needed)
{
	size_t		new_cap;
	PgRaftLogEntry *new_log;

	if (needed <= raft->log_cap)
		return true;

	new_cap = (raft->log_cap == 0) ? 32 : raft->log_cap * 2;
	while (new_cap < needed)
		new_cap *= 2;

	new_log = realloc(raft->log, new_cap * sizeof(PgRaftLogEntry));
	if (new_log == NULL)
		return false;

	raft->log = new_log;
	raft->log_cap = new_cap;
	return true;
}

static void
notify_state_change(PgRaftCore *raft)
{
	if (raft->cb.on_state_change != NULL)
		raft->cb.on_state_change(raft->role, raft->current_term, raft->leader_id, raft->cb_ctx);
}

static void
persist_meta(PgRaftCore *raft)
{
	if (raft->cb.persist_meta != NULL)
		(void) raft->cb.persist_meta(raft->current_term, raft->voted_for, raft->cb_ctx);
}

static void
persist_log(PgRaftCore *raft)
{
	if (raft->cb.persist_log != NULL)
		(void) raft->cb.persist_log(raft->log, raft->log_len, raft->cb_ctx);
}

static void
apply_committed_entries(PgRaftCore *raft)
{
	while (raft->last_applied < raft->commit_index && raft->last_applied < (uint64_t) raft->log_len)
	{
		raft->last_applied++;
		if (raft->cb.on_apply != NULL)
			raft->cb.on_apply(&raft->log[raft->last_applied - 1], raft->cb_ctx);
	}
}

static void
become_follower(PgRaftCore *raft, uint64_t new_term, int32_t new_leader, int64_t now_ms)
{
	bool		term_changed = (new_term > raft->current_term);
	bool		state_changed = term_changed ||
	(raft->role != PG_RAFT_ROLE_FOLLOWER) ||
	(raft->leader_id != new_leader);

	if (term_changed)
	{
		raft->current_term = new_term;
		raft->voted_for = 0;
	}

	raft->role = PG_RAFT_ROLE_FOLLOWER;
	raft->leader_id = new_leader;
	raft->in_prevote = false;

	if (term_changed)
		persist_meta(raft);

	if (new_leader != 0)
	{
		raft->last_leader_contact_ms = now_ms;
		reset_election_deadline(raft, now_ms);
	}

	if (state_changed)
		notify_state_change(raft);
}

static void
send_append_to_peer(PgRaftCore *raft, int peer_idx)
{
	PgRaftAppendReq req;
	uint64_t	next_idx;
	uint64_t	prev_idx;
	uint32_t	count = 0;

	if (raft->cb.send_append_req == NULL)
		return;

	next_idx = raft->peers[peer_idx].next_index;
	if (next_idx == 0)
		next_idx = 1;
	if (next_idx > log_last_index(raft) + 1)
		next_idx = log_last_index(raft) + 1;

	prev_idx = next_idx - 1;

	memset(&req, 0, sizeof(req));
	req.term = raft->current_term;
	req.leader_id = raft->self_id;
	req.prev_log_index = prev_idx;
	req.prev_log_term = log_term_at(raft, prev_idx);
	req.leader_commit = raft->commit_index;

	while (next_idx + count <= log_last_index(raft) && count < PG_RAFT_MAX_APPEND_BATCH)
	{
		req.entries[count] = raft->log[(next_idx + count) - 1];
		count++;
	}
	req.entry_count = count;

	raft->cb.send_append_req(raft->peers[peer_idx].node_id, &req, raft->cb_ctx);
}

static void
broadcast_append_entries(PgRaftCore *raft, int64_t now_ms)
{
	raft->last_heartbeat_ms = now_ms;
	for (int i = 0; i < raft->peer_count; i++)
	{
		if (raft->peers[i].node_id == raft->self_id)
		{
			raft->peers[i].last_ack_ms = now_ms;
			raft->peers[i].match_index = log_last_index(raft);
			continue;
		}
		send_append_to_peer(raft, i);
	}
}

static void
become_leader(PgRaftCore *raft, int64_t now_ms)
{
	uint64_t	next_idx = log_last_index(raft) + 1;

	raft->role = PG_RAFT_ROLE_LEADER;
	raft->leader_id = raft->self_id;
	raft->in_prevote = false;
	raft->last_leader_contact_ms = now_ms;

	for (int i = 0; i < raft->peer_count; i++)
	{
		raft->peers[i].next_index = next_idx;
		raft->peers[i].match_index = (raft->peers[i].node_id == raft->self_id)
			? log_last_index(raft)
			: 0;
		raft->peers[i].last_ack_ms = now_ms;
	}

	notify_state_change(raft);
	broadcast_append_entries(raft, now_ms);
}

static void
start_real_election(PgRaftCore *raft, int64_t now_ms)
{
	PgRaftVoteReq req;
	int			votes = 0;

	raft->current_term++;
	raft->role = PG_RAFT_ROLE_CANDIDATE;
	raft->voted_for = raft->self_id;
	raft->leader_id = 0;
	raft->in_prevote = false;

	for (int i = 0; i < raft->peer_count; i++)
	{
		bool		is_self = (raft->peers[i].node_id == raft->self_id);

		raft->peers[i].vote_granted = is_self;
		if (is_self)
			votes++;
	}

	persist_meta(raft);
	reset_election_deadline(raft, now_ms);
	notify_state_change(raft);

	if (votes >= quorum_size(raft))
	{
		become_leader(raft, now_ms);
		return;
	}

	memset(&req, 0, sizeof(req));
	req.term = raft->current_term;
	req.candidate_id = raft->self_id;
	req.last_log_index = log_last_index(raft);
	req.last_log_term = log_last_term(raft);
	req.is_prevote = false;

	if (raft->cb.fill_vote_req != NULL)
		raft->cb.fill_vote_req(&req, raft->cb_ctx);

	for (int i = 0; i < raft->peer_count; i++)
	{
		if (raft->peers[i].node_id == raft->self_id)
			continue;
		if (raft->cb.send_vote_req != NULL)
			raft->cb.send_vote_req(raft->peers[i].node_id, &req, raft->cb_ctx);
	}
}

static void
start_prevote(PgRaftCore *raft, int64_t now_ms)
{
	PgRaftVoteReq req;
	int			votes = 0;

	raft->in_prevote = true;
	for (int i = 0; i < raft->peer_count; i++)
	{
		bool		is_self = (raft->peers[i].node_id == raft->self_id);

		raft->peers[i].prevote_granted = is_self;
		if (is_self)
			votes++;
	}

	reset_election_deadline(raft, now_ms);

	if (votes >= quorum_size(raft))
	{
		start_real_election(raft, now_ms);
		return;
	}

	memset(&req, 0, sizeof(req));
	req.term = raft->current_term + 1;
	req.candidate_id = raft->self_id;
	req.last_log_index = log_last_index(raft);
	req.last_log_term = log_last_term(raft);
	req.is_prevote = true;

	if (raft->cb.fill_vote_req != NULL)
		raft->cb.fill_vote_req(&req, raft->cb_ctx);

	for (int i = 0; i < raft->peer_count; i++)
	{
		if (raft->peers[i].node_id == raft->self_id)
			continue;
		if (raft->cb.send_vote_req != NULL)
			raft->cb.send_vote_req(raft->peers[i].node_id, &req, raft->cb_ctx);
	}
}

static void
advance_leader_commit(PgRaftCore *raft, int64_t now_ms)
{
	int			needed = quorum_size(raft);

	for (uint64_t idx = log_last_index(raft); idx > raft->commit_index; idx--)
	{
		int			replicated = 0;

		if (log_term_at(raft, idx) != raft->current_term)
			continue;

		for (int i = 0; i < raft->peer_count; i++)
		{
			if (raft->peers[i].match_index >= idx)
				replicated++;
		}

		if (replicated >= needed)
		{
			raft->commit_index = idx;
			apply_committed_entries(raft);
			notify_state_change(raft);
			/* Notify followers of the new commit_index immediately. */
			broadcast_append_entries(raft, now_ms);
			break;
		}
	}
}

PgRaftCore *
pg_raft_core_create(int self_id,
					const int *peer_ids,
					int peer_count,
					int election_timeout_ms,
					int heartbeat_ms,
					int64_t now_ms,
					const PgRaftCallbacks *callbacks,
					void *cb_ctx)
{
	PgRaftCore *raft;

	if (peer_ids == NULL || peer_count <= 0 || peer_count > PG_RAFT_MAX_PEERS)
		return NULL;

	raft = calloc(1, sizeof(PgRaftCore));
	if (raft == NULL)
		return NULL;

	raft->self_id = self_id;
	raft->peer_count = peer_count;
	raft->role = PG_RAFT_ROLE_FOLLOWER;
	raft->election_timeout_ms = (election_timeout_ms > 0) ? election_timeout_ms : PG_RAFT_DEFAULT_ELECTION_TIMEOUT_MS;
	raft->heartbeat_ms = (heartbeat_ms > 0) ? heartbeat_ms : PG_RAFT_DEFAULT_HEARTBEAT_MS;
	raft->rng_state = ((uint64_t) self_id * 0x9E3779B97F4A7C15ULL) ^
		((uint64_t) now_ms * 0xBF58476D1CE4E5B9ULL) ^
		((uint64_t) getpid() << 16);

	if (callbacks != NULL)
		raft->cb = *callbacks;
	raft->cb_ctx = cb_ctx;

	for (int i = 0; i < peer_count; i++)
		raft->peers[i].node_id = peer_ids[i];

	reset_election_deadline(raft, now_ms);
	return raft;
}

void
pg_raft_core_destroy(PgRaftCore *raft)
{
	if (raft == NULL)
		return;
	free(raft->log);
	free(raft);
}

bool
pg_raft_core_restore(PgRaftCore *raft,
					 uint64_t term,
					 int32_t voted_for,
					 const PgRaftLogEntry *entries,
					 size_t entry_count)
{
	if (raft == NULL)
		return false;

	raft->current_term = term;
	raft->voted_for = voted_for;

	if (entry_count > 0)
	{
		if (entries == NULL || !log_ensure_capacity(raft, entry_count))
			return false;
		memcpy(raft->log, entries, entry_count * sizeof(PgRaftLogEntry));
		raft->log_len = entry_count;
	}
	else
	{
		raft->log_len = 0;
	}

	return true;
}

void
pg_raft_core_set_timings(PgRaftCore *raft, int election_timeout_ms, int heartbeat_ms)
{
	if (raft == NULL)
		return;
	if (election_timeout_ms > 0)
		raft->election_timeout_ms = election_timeout_ms;
	if (heartbeat_ms > 0)
		raft->heartbeat_ms = heartbeat_ms;
}

void
pg_raft_core_set_prevote(PgRaftCore *raft, bool enabled)
{
	if (raft != NULL)
		raft->prevote_enabled = enabled;
}

void
pg_raft_core_set_election_deadline(PgRaftCore *raft, int64_t deadline_ms)
{
	if (raft != NULL)
		raft->election_deadline_ms = deadline_ms;
}

void
pg_raft_core_set_bootstrap_primary(PgRaftCore *raft, bool is_primary, int64_t now_ms)
{
	if (raft == NULL)
		return;
	raft->bootstrap_primary = is_primary;
	if (raft->role == PG_RAFT_ROLE_FOLLOWER && raft->leader_id == 0)
		reset_election_deadline(raft, now_ms);
}

void
pg_raft_core_tick(PgRaftCore *raft, int64_t now_ms)
{
	if (raft == NULL)
		return;

	if (raft->role == PG_RAFT_ROLE_LEADER)
	{
		if (now_ms - raft->last_heartbeat_ms >= raft->heartbeat_ms)
			broadcast_append_entries(raft, now_ms);
		return;
	}

	if (now_ms >= raft->election_deadline_ms)
	{
		if (raft->prevote_enabled)
			start_prevote(raft, now_ms);
		else
			start_real_election(raft, now_ms);
	}
}

void
pg_raft_core_handle_vote_req(PgRaftCore *raft, int sender_id,
							 const PgRaftVoteReq *req, int64_t now_ms)
{
	PgRaftVoteResp resp;
	uint64_t	my_last_term;
	uint64_t	my_last_idx;
	bool		log_ok;
	bool		extra_ok;

	if (raft == NULL || req == NULL)
		return;

	memset(&resp, 0, sizeof(resp));
	resp.term = raft->current_term;
	resp.vote_granted = false;
	resp.is_prevote = req->is_prevote;

	/*
	 * Pre-Vote does not mutate term or voted_for. Reject if we still have a
	 * live leader (heard within election_timeout_ms) so a rejoining node does
	 * not disrupt a stable cluster.
	 */
	if (req->is_prevote)
	{
		bool		leader_recent = (raft->role == PG_RAFT_ROLE_LEADER) ||
		((raft->leader_id != 0) &&
		 (raft->last_leader_contact_ms > 0) &&
		 ((now_ms - raft->last_leader_contact_ms) < raft->election_timeout_ms));

		if (leader_recent || req->term < raft->current_term)
		{
			if (raft->cb.send_vote_resp != NULL)
				raft->cb.send_vote_resp(sender_id, &resp, raft->cb_ctx);
			return;
		}

		my_last_term = log_last_term(raft);
		my_last_idx = log_last_index(raft);
		log_ok = (req->last_log_term > my_last_term) ||
			(req->last_log_term == my_last_term && req->last_log_index >= my_last_idx);
		extra_ok = (raft->cb.check_vote_eligibility == NULL) ||
			raft->cb.check_vote_eligibility(req, raft->cb_ctx);

		resp.vote_granted = (log_ok && extra_ok);
		if (raft->cb.send_vote_resp != NULL)
			raft->cb.send_vote_resp(sender_id, &resp, raft->cb_ctx);
		return;
	}

	if (req->term < raft->current_term)
	{
		if (raft->cb.send_vote_resp != NULL)
			raft->cb.send_vote_resp(sender_id, &resp, raft->cb_ctx);
		return;
	}

	if (req->term > raft->current_term)
		become_follower(raft, req->term, 0, now_ms);

	resp.term = raft->current_term;

	my_last_term = log_last_term(raft);
	my_last_idx = log_last_index(raft);
	log_ok = (req->last_log_term > my_last_term) ||
		(req->last_log_term == my_last_term && req->last_log_index >= my_last_idx);
	extra_ok = (raft->cb.check_vote_eligibility == NULL) ||
		raft->cb.check_vote_eligibility(req, raft->cb_ctx);

	if ((raft->voted_for == 0 || raft->voted_for == req->candidate_id) &&
		log_ok && extra_ok)
	{
		raft->voted_for = req->candidate_id;
		persist_meta(raft);
		reset_election_deadline(raft, now_ms);
		resp.vote_granted = true;
		notify_state_change(raft);
	}

	if (raft->cb.send_vote_resp != NULL)
		raft->cb.send_vote_resp(sender_id, &resp, raft->cb_ctx);
}

void
pg_raft_core_handle_vote_resp(PgRaftCore *raft, int sender_id,
							  const PgRaftVoteResp *resp, int64_t now_ms)
{
	int			peer_idx;
	int			votes = 0;

	if (raft == NULL || resp == NULL)
		return;

	if (!resp->is_prevote && resp->term > raft->current_term)
	{
		become_follower(raft, resp->term, 0, now_ms);
		return;
	}

	peer_idx = find_peer_index(raft, sender_id);
	if (peer_idx < 0)
		return;

	if (resp->is_prevote)
	{
		if (!raft->in_prevote || raft->role == PG_RAFT_ROLE_LEADER)
			return;
		if (!resp->vote_granted)
			return;

		raft->peers[peer_idx].prevote_granted = true;
		for (int i = 0; i < raft->peer_count; i++)
		{
			if (raft->peers[i].prevote_granted)
				votes++;
		}
		if (votes >= quorum_size(raft))
			start_real_election(raft, now_ms);
		return;
	}

	if (raft->role != PG_RAFT_ROLE_CANDIDATE || resp->term != raft->current_term)
		return;

	if (!resp->vote_granted)
		return;

	raft->peers[peer_idx].vote_granted = true;
	for (int i = 0; i < raft->peer_count; i++)
	{
		if (raft->peers[i].vote_granted)
			votes++;
	}

	if (votes >= quorum_size(raft))
		become_leader(raft, now_ms);
}

void
pg_raft_core_handle_append_req(PgRaftCore *raft, int sender_id,
							   const PgRaftAppendReq *req, int64_t now_ms)
{
	PgRaftAppendResp resp;
	bool		log_dirty = false;

	if (raft == NULL || req == NULL)
		return;

	memset(&resp, 0, sizeof(resp));
	resp.term = raft->current_term;
	resp.success = false;
	resp.match_index = log_last_index(raft);

	if (req->term < raft->current_term)
	{
		if (raft->cb.send_append_resp != NULL)
			raft->cb.send_append_resp(sender_id, &resp, raft->cb_ctx);
		return;
	}

	become_follower(raft, req->term, req->leader_id, now_ms);
	resp.term = raft->current_term;

	if (req->prev_log_index > 0)
	{
		if (req->prev_log_index > log_last_index(raft) ||
			log_term_at(raft, req->prev_log_index) != req->prev_log_term)
		{
			uint64_t	hint = log_last_index(raft);

			if (req->prev_log_index - 1 < hint)
				hint = req->prev_log_index - 1;
			resp.match_index = hint;
			if (raft->cb.send_append_resp != NULL)
				raft->cb.send_append_resp(sender_id, &resp, raft->cb_ctx);
			return;
		}
	}

	for (uint32_t i = 0; i < req->entry_count; i++)
	{
		const PgRaftLogEntry *e = &req->entries[i];

		if (e->index == 0)
			continue;

		if (e->index <= log_last_index(raft))
		{
			if (log_term_at(raft, e->index) != e->term)
			{
				raft->log_len = (size_t) (e->index - 1);
				log_dirty = true;
			}
			else
			{
				continue;
			}
		}

		if (e->index == log_last_index(raft) + 1)
		{
			if (!log_ensure_capacity(raft, raft->log_len + 1))
				break;
			raft->log[raft->log_len] = *e;
			raft->log_len++;
			log_dirty = true;
		}
	}

	if (log_dirty)
		persist_log(raft);

	if (req->leader_commit > raft->commit_index)
	{
		uint64_t	new_commit = req->leader_commit;

		if (new_commit > log_last_index(raft))
			new_commit = log_last_index(raft);
		if (new_commit > raft->commit_index)
		{
			raft->commit_index = new_commit;
			apply_committed_entries(raft);
			notify_state_change(raft);
		}
	}

	resp.success = true;
	resp.match_index = log_last_index(raft);
	if (raft->cb.send_append_resp != NULL)
		raft->cb.send_append_resp(sender_id, &resp, raft->cb_ctx);
}

void
pg_raft_core_handle_append_resp(PgRaftCore *raft, int sender_id,
								const PgRaftAppendResp *resp, int64_t now_ms)
{
	int			peer_idx;

	if (raft == NULL || resp == NULL)
		return;

	if (resp->term > raft->current_term)
	{
		become_follower(raft, resp->term, 0, now_ms);
		return;
	}

	if (raft->role != PG_RAFT_ROLE_LEADER || resp->term != raft->current_term)
		return;

	peer_idx = find_peer_index(raft, sender_id);
	if (peer_idx < 0)
		return;

	raft->peers[peer_idx].last_ack_ms = now_ms;

	if (resp->success)
	{
		if (resp->match_index > raft->peers[peer_idx].match_index)
			raft->peers[peer_idx].match_index = resp->match_index;
		raft->peers[peer_idx].next_index = raft->peers[peer_idx].match_index + 1;
		advance_leader_commit(raft, now_ms);
		return;
	}

	if (raft->peers[peer_idx].next_index > 1)
	{
		uint64_t	candidate_next = resp->match_index + 1;

		if (candidate_next >= raft->peers[peer_idx].next_index)
			candidate_next = raft->peers[peer_idx].next_index - 1;
		if (candidate_next < 1)
			candidate_next = 1;
		raft->peers[peer_idx].next_index = candidate_next;
		send_append_to_peer(raft, peer_idx);
	}
}

bool
pg_raft_core_propose(PgRaftCore *raft,
					 const uint8_t *data,
					 uint32_t data_len,
					 int64_t now_ms,
					 uint64_t *out_index)
{
	PgRaftLogEntry entry;

	if (raft == NULL || raft->role != PG_RAFT_ROLE_LEADER)
		return false;
	if (data_len > PG_RAFT_LOG_DATA_MAX || (data_len > 0 && data == NULL))
		return false;

	if (!log_ensure_capacity(raft, raft->log_len + 1))
		return false;

	memset(&entry, 0, sizeof(entry));
	entry.index = log_last_index(raft) + 1;
	entry.term = raft->current_term;
	entry.data_len = data_len;
	if (data_len > 0)
		memcpy(entry.data, data, data_len);

	raft->log[raft->log_len] = entry;
	raft->log_len++;
	persist_log(raft);

	for (int i = 0; i < raft->peer_count; i++)
	{
		if (raft->peers[i].node_id == raft->self_id)
			raft->peers[i].match_index = entry.index;
	}

	if (out_index != NULL)
		*out_index = entry.index;

	if (quorum_size(raft) == 1)
		advance_leader_commit(raft, now_ms);
	else
		broadcast_append_entries(raft, now_ms);

	return true;
}

void
pg_raft_core_step_down(PgRaftCore *raft, int64_t now_ms)
{
	if (raft == NULL || raft->role == PG_RAFT_ROLE_FOLLOWER)
		return;
	become_follower(raft, raft->current_term, 0, now_ms);
	reset_election_deadline(raft, now_ms);
}

bool
pg_raft_core_quorum_alive(const PgRaftCore *raft, int64_t now_ms, int64_t lease_ms)
{
	int			alive = 0;

	if (raft == NULL || raft->role != PG_RAFT_ROLE_LEADER)
		return false;

	for (int i = 0; i < raft->peer_count; i++)
	{
		if (raft->peers[i].node_id == raft->self_id)
		{
			alive++;
			continue;
		}
		if (raft->peers[i].last_ack_ms > 0 &&
			(now_ms - raft->peers[i].last_ack_ms) <= lease_ms)
			alive++;
	}

	return alive >= quorum_size(raft);
}

PgRaftRole
pg_raft_core_role(const PgRaftCore *raft)
{
	return (raft != NULL) ? raft->role : PG_RAFT_ROLE_FOLLOWER;
}

uint64_t
pg_raft_core_term(const PgRaftCore *raft)
{
	return (raft != NULL) ? raft->current_term : 0;
}

int32_t
pg_raft_core_voted_for(const PgRaftCore *raft)
{
	return (raft != NULL) ? raft->voted_for : 0;
}

int32_t
pg_raft_core_leader_id(const PgRaftCore *raft)
{
	return (raft != NULL) ? raft->leader_id : 0;
}

uint64_t
pg_raft_core_commit_index(const PgRaftCore *raft)
{
	return (raft != NULL) ? raft->commit_index : 0;
}

uint64_t
pg_raft_core_last_log_index(const PgRaftCore *raft)
{
	return (raft != NULL) ? log_last_index(raft) : 0;
}

uint64_t
pg_raft_core_last_log_term(const PgRaftCore *raft)
{
	return (raft != NULL) ? log_last_term(raft) : 0;
}

int64_t
pg_raft_core_last_leader_contact_ms(const PgRaftCore *raft)
{
	return (raft != NULL) ? raft->last_leader_contact_ms : 0;
}
