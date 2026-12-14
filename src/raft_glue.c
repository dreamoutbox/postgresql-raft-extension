#include "postgres.h"

#include <stdlib.h>
#include <string.h>

#include "access/xlog.h"
#include "access/xlogrecovery.h"
#include "replication/walreceiver.h"

#include "fence.h"
#include "guc.h"
#include "pg_actions.h"
#include "raft_cmd.h"
#include "raft_glue.h"
#include "shmem.h"
#include "storage.h"
#include "sync_mode.h"
#include "wal_position.h"

#define PG_RAFT_STATUS_FLUSH_MS 1000
#define PG_RAFT_VOTE_REQ_WIRE_SIZE 42u
#define PG_RAFT_VOTE_RESP_WIRE_SIZE 10u
#define PG_RAFT_APPEND_HDR_WIRE_SIZE 40u
#define PG_RAFT_APPEND_RESP_WIRE_SIZE 17u
#define PG_RAFT_RPC_BUF_SIZE 8192u

struct PgRaftGlue
{
	int			self_id;
	char		state_dir[256];
	int			peer_count;
	PgRaftPeerConfig peers[PG_RAFT_MAX_PEERS];
	PgRaftCore *core;
	PgRaftTransport *transport;
	int			election_timeout_ms;
	int			heartbeat_ms;
	int64_t		last_status_flush_ms;
	bool		last_in_recovery;
	bool		was_ever_leader;
	bool		fenced;
	int			applied_sync_mode;
	uint64_t	proposed_primary_term;
	int32_t		committed_primary_id;
	uint64_t	committed_primary_term;
	uint64_t	promote_requested_term;
	int64_t		promote_requested_ms;
	int32_t		following_leader_id;
	uint64_t	following_term;
	char		last_action[PG_RAFT_MSG_MAX];
	char		last_error[PG_RAFT_MSG_MAX];
};

static void
put_be32(uint8_t *dst, uint32_t v)
{
	dst[0] = (uint8_t) ((v >> 24) & 0xFFu);
	dst[1] = (uint8_t) ((v >> 16) & 0xFFu);
	dst[2] = (uint8_t) ((v >> 8) & 0xFFu);
	dst[3] = (uint8_t) (v & 0xFFu);
}

static void
put_be64(uint8_t *dst, uint64_t v)
{
	put_be32(dst, (uint32_t) (v >> 32));
	put_be32(dst + 4, (uint32_t) (v & 0xFFFFFFFFu));
}

static uint32_t
get_be32(const uint8_t *src)
{
	return ((uint32_t) src[0] << 24) |
		((uint32_t) src[1] << 16) |
		((uint32_t) src[2] << 8) |
		(uint32_t) src[3];
}

static uint64_t
get_be64(const uint8_t *src)
{
	return ((uint64_t) get_be32(src) << 32) | (uint64_t) get_be32(src + 4);
}

static void
publish_state(PgRaftGlue *glue, int64_t now_ms)
{
	PgRaftNodeState st;
	PgRaftStatusSnapshot snap;
	bool		in_rec = RecoveryInProgress();

	memset(&st, 0, sizeof(st));
	st.node_id = glue->self_id;
	st.role = pg_raft_core_role(glue->core);
	st.term = pg_raft_core_term(glue->core);
	st.voted_for = pg_raft_core_voted_for(glue->core);
	st.leader_id = pg_raft_core_leader_id(glue->core);
	st.commit_index = pg_raft_core_commit_index(glue->core);
	st.last_log_index = pg_raft_core_last_log_index(glue->core);
	st.last_log_term = pg_raft_core_last_log_term(glue->core);
	st.in_recovery = in_rec;
	strlcpy(st.last_action, glue->last_action, sizeof(st.last_action));
	strlcpy(st.last_error, glue->last_error, sizeof(st.last_error));

	pg_raft_shmem_set_state(&st);

	memset(&snap, 0, sizeof(snap));
	snap.node_id = st.node_id;
	snap.role = pg_raft_role_name(st.role);
	snap.term = st.term;
	snap.voted_for = st.voted_for;
	snap.leader_id = st.leader_id;
	snap.commit_index = st.commit_index;
	snap.last_log_index = st.last_log_index;
	snap.last_log_term = st.last_log_term;
	snap.in_recovery = st.in_recovery;
	snap.last_action = st.last_action;
	snap.last_error = st.last_error;

	(void) pg_raft_storage_write_status_json(glue->state_dir, &snap);
	glue->last_status_flush_ms = now_ms;
}

static void
cb_send_vote_req(int dest_id, const PgRaftVoteReq *req, void *ctx)
{
	PgRaftGlue *glue = (PgRaftGlue *) ctx;
	uint8_t		buf[PG_RAFT_VOTE_REQ_WIRE_SIZE];

	if (glue->transport == NULL)
		return;

	put_be64(buf + 0, req->term);
	put_be32(buf + 8, (uint32_t) req->candidate_id);
	put_be64(buf + 12, req->last_log_index);
	put_be64(buf + 20, req->last_log_term);
	buf[28] = req->is_prevote ? 1u : 0u;
	buf[29] = req->is_primary ? 1u : 0u;
	put_be32(buf + 30, req->timeline);
	put_be64(buf + 34, req->wal_lsn);

	(void) pg_raft_transport_send(glue->transport, dest_id,
								  PG_RAFT_FRAME_REQUEST_VOTE, req->term,
								  buf, sizeof(buf));
}

static void
cb_send_vote_resp(int dest_id, const PgRaftVoteResp *resp, void *ctx)
{
	PgRaftGlue *glue = (PgRaftGlue *) ctx;
	uint8_t		buf[PG_RAFT_VOTE_RESP_WIRE_SIZE];

	if (glue->transport == NULL)
		return;

	put_be64(buf + 0, resp->term);
	buf[8] = resp->vote_granted ? 1u : 0u;
	buf[9] = resp->is_prevote ? 1u : 0u;

	(void) pg_raft_transport_send(glue->transport, dest_id,
								  PG_RAFT_FRAME_REQUEST_VOTE_RESP, resp->term,
								  buf, sizeof(buf));
}

static void
cb_send_append_req(int dest_id, const PgRaftAppendReq *req, void *ctx)
{
	PgRaftGlue *glue = (PgRaftGlue *) ctx;
	uint8_t		buf[PG_RAFT_RPC_BUF_SIZE];
	size_t		off = 0;

	if (glue->transport == NULL)
		return;

	put_be64(buf + 0, req->term);
	put_be32(buf + 8, (uint32_t) req->leader_id);
	put_be64(buf + 12, req->prev_log_index);
	put_be64(buf + 20, req->prev_log_term);
	put_be64(buf + 28, req->leader_commit);
	put_be32(buf + 36, req->entry_count);
	off = PG_RAFT_APPEND_HDR_WIRE_SIZE;

	for (uint32_t i = 0; i < req->entry_count; i++)
	{
		const PgRaftLogEntry *e = &req->entries[i];
		size_t		need = 8 + 8 + 4 + e->data_len;

		if (off + need > sizeof(buf))
			break;

		put_be64(buf + off, e->index);
		off += 8;
		put_be64(buf + off, e->term);
		off += 8;
		put_be32(buf + off, e->data_len);
		off += 4;
		if (e->data_len > 0)
		{
			memcpy(buf + off, e->data, e->data_len);
			off += e->data_len;
		}
	}

	(void) pg_raft_transport_send(glue->transport, dest_id,
								  PG_RAFT_FRAME_APPEND_ENTRIES, req->term,
								  buf, (uint32_t) off);
}

static void
cb_send_append_resp(int dest_id, const PgRaftAppendResp *resp, void *ctx)
{
	PgRaftGlue *glue = (PgRaftGlue *) ctx;
	uint8_t		buf[PG_RAFT_APPEND_RESP_WIRE_SIZE];

	if (glue->transport == NULL)
		return;

	put_be64(buf + 0, resp->term);
	buf[8] = resp->success ? 1u : 0u;
	put_be64(buf + 9, resp->match_index);

	(void) pg_raft_transport_send(glue->transport, dest_id,
								  PG_RAFT_FRAME_APPEND_ENTRIES_RESP, resp->term,
								  buf, sizeof(buf));
}

static bool
cb_persist_meta(uint64_t term, int32_t voted_for, void *ctx)
{
	PgRaftGlue *glue = (PgRaftGlue *) ctx;
	PgRaftMeta	meta;
	PgRaftStorageStatus st;

	meta.current_term = term;
	meta.voted_for = voted_for;
	st = pg_raft_storage_save_meta(glue->state_dir, &meta);
	if (st != PG_RAFT_STORAGE_OK)
	{
		ereport(WARNING,
				(errmsg("pg_raft: failed to persist meta.dat in %s (status=%d)",
						glue->state_dir, (int) st)));
		return false;
	}
	return true;
}

static bool
cb_persist_log(const PgRaftLogEntry *entries, size_t count, void *ctx)
{
	PgRaftGlue *glue = (PgRaftGlue *) ctx;
	PgRaftStorageStatus st;

	st = pg_raft_storage_save_log(glue->state_dir, entries, count);
	if (st != PG_RAFT_STORAGE_OK)
	{
		ereport(WARNING,
				(errmsg("pg_raft: failed to persist log.dat in %s (status=%d)",
						glue->state_dir, (int) st)));
		return false;
	}
	return true;
}

static const char *
find_peer_host(const PgRaftGlue *glue, int node_id)
{
	for (int i = 0; i < glue->peer_count; i++)
	{
		if (glue->peers[i].node_id == node_id)
			return glue->peers[i].host;
	}
	return NULL;
}

static void
cb_on_apply(const PgRaftLogEntry *entry, void *ctx)
{
	PgRaftGlue *glue = (PgRaftGlue *) ctx;
	PgRaftCommand cmd;

	if (pg_raft_cmd_decode(entry->data, entry->data_len, &cmd) &&
		cmd.type == PG_RAFT_CMD_SET_PRIMARY)
	{
		glue->committed_primary_id = cmd.primary_node_id;
		glue->committed_primary_term = cmd.term;
		ereport(LOG,
				(errmsg("pg_raft: node %d committed PRIMARY(node_id=%d, term=%llu) at index=%llu",
						glue->self_id,
						cmd.primary_node_id,
						(unsigned long long) cmd.term,
						(unsigned long long) entry->index)));
		return;
	}

	ereport(LOG,
			(errmsg("pg_raft: node %d applied log index=%llu term=%llu len=%u",
					glue->self_id,
					(unsigned long long) entry->index,
					(unsigned long long) entry->term,
					entry->data_len)));
}

static void
read_local_wal_position(PgRaftWalPosition *out)
{
	TimeLineID	tli = 0;

	if (!RecoveryInProgress())
	{
		out->is_primary = true;
		out->lsn = (uint64_t) GetFlushRecPtr(&tli);
		out->timeline = (uint32_t) tli;
	}
	else
	{
		TimeLineID	replay_tli = 0;
		XLogRecPtr	replay_lsn = GetXLogReplayRecPtr(&replay_tli);

		out->is_primary = false;
		out->lsn = (uint64_t) replay_lsn;
		out->timeline = (uint32_t) replay_tli;

		/*
		 * In quorum sync mode, synchronous_commit='on' guarantees committed WAL
		 * is flushed to disk on a sync standby (even if replay lags slightly).
		 * Compare the higher of flush and replay LSN so sync standbys are always
		 * electable and cannot be outvoted by a standby missing flushed WAL.
		 */
		if (pg_raft_sync_mode == PG_RAFT_SYNC_QUORUM)
		{
			TimeLineID	recv_tli = 0;
			XLogRecPtr	flush_lsn = GetWalRcvFlushRecPtr(NULL, &recv_tli);

			if (recv_tli > replay_tli ||
				(recv_tli == replay_tli && flush_lsn > replay_lsn))
			{
				out->timeline = (uint32_t) recv_tli;
				out->lsn = (uint64_t) flush_lsn;
			}
		}
	}
}

static void
cb_fill_vote_req(PgRaftVoteReq *req, void *ctx)
{
	PgRaftWalPosition pos;

	(void) ctx;
	read_local_wal_position(&pos);
	req->is_primary = pos.is_primary;
	req->timeline = pos.timeline;
	req->wal_lsn = pos.lsn;
}

static bool
cb_check_vote_eligibility(const PgRaftVoteReq *req, void *ctx)
{
	PgRaftGlue *glue = (PgRaftGlue *) ctx;
	PgRaftWalPosition candidate;
	PgRaftWalPosition voter;
	bool		ok;

	candidate.is_primary = req->is_primary;
	candidate.timeline = req->timeline;
	candidate.lsn = req->wal_lsn;

	read_local_wal_position(&voter);
	ok = pg_raft_wal_position_eligible(&candidate, &voter);
	if (!ok)
	{
		ereport(LOG,
				(errmsg("pg_raft: node %d rejected %s from candidate %d "
						"(cand primary=%d tli=%u lsn=%X/%08X vs local primary=%d tli=%u lsn=%X/%08X)",
						glue->self_id,
						req->is_prevote ? "prevote" : "vote",
						req->candidate_id,
						candidate.is_primary ? 1 : 0,
						candidate.timeline,
						(uint32) (candidate.lsn >> 32),
						(uint32) (candidate.lsn & 0xFFFFFFFFu),
						voter.is_primary ? 1 : 0,
						voter.timeline,
						(uint32) (voter.lsn >> 32),
						(uint32) (voter.lsn & 0xFFFFFFFFu))));
	}
	return ok;
}

static void
cb_on_state_change(PgRaftRole role, uint64_t term, int32_t leader_id, void *ctx)
{
	PgRaftGlue *glue = (PgRaftGlue *) ctx;

	ereport(LOG,
			(errmsg("pg_raft: node %d state -> role=%s term=%llu leader=%d",
					glue->self_id,
					pg_raft_role_name(role),
					(unsigned long long) term,
					leader_id)));

	publish_state(glue, pg_raft_monotonic_ms());
}

PgRaftGlue *
pg_raft_glue_create(int self_id,
					const PgRaftPeerConfig *peers,
					int peer_count,
					const char *state_dir,
					int election_timeout_ms,
					int heartbeat_ms)
{
	PgRaftGlue *glue;
	PgRaftCallbacks cb;
	int			peer_ids[PG_RAFT_MAX_PEERS];
	PgRaftMeta	meta;
	PgRaftLogEntry *entries = NULL;
	size_t		entry_count = 0;
	PgRaftStorageStatus st;
	int64_t		now_ms = pg_raft_monotonic_ms();

	if (peer_count <= 0 || peer_count > PG_RAFT_MAX_PEERS || state_dir == NULL)
		return NULL;

	glue = calloc(1, sizeof(PgRaftGlue));
	if (glue == NULL)
		return NULL;

	glue->self_id = self_id;
	strlcpy(glue->state_dir, state_dir, sizeof(glue->state_dir));
	glue->peer_count = peer_count;
	memcpy(glue->peers, peers, sizeof(PgRaftPeerConfig) * (size_t) peer_count);
	glue->election_timeout_ms = election_timeout_ms;
	glue->heartbeat_ms = heartbeat_ms;
	glue->last_in_recovery = RecoveryInProgress();
	glue->applied_sync_mode = -1;

	for (int i = 0; i < peer_count; i++)
		peer_ids[i] = peers[i].node_id;

	memset(&cb, 0, sizeof(cb));
	cb.send_vote_req = cb_send_vote_req;
	cb.send_vote_resp = cb_send_vote_resp;
	cb.send_append_req = cb_send_append_req;
	cb.send_append_resp = cb_send_append_resp;
	cb.persist_meta = cb_persist_meta;
	cb.persist_log = cb_persist_log;
	cb.on_apply = cb_on_apply;
	cb.on_state_change = cb_on_state_change;
	cb.fill_vote_req = cb_fill_vote_req;
	cb.check_vote_eligibility = cb_check_vote_eligibility;

	glue->core = pg_raft_core_create(self_id, peer_ids, peer_count,
									 election_timeout_ms, heartbeat_ms,
									 now_ms, &cb, glue);
	if (glue->core == NULL)
	{
		free(glue);
		return NULL;
	}

	pg_raft_core_set_prevote(glue->core, true);
	pg_raft_core_set_bootstrap_primary(glue->core, !RecoveryInProgress(), now_ms);

	st = pg_raft_storage_load_meta(state_dir, &meta);
	if (st != PG_RAFT_STORAGE_OK)
		ereport(WARNING,
				(errmsg("pg_raft: meta.dat load failed in %s (status=%d); starting at term 0",
						state_dir, (int) st)));

	st = pg_raft_storage_load_log(state_dir, &entries, &entry_count);
	if (st != PG_RAFT_STORAGE_OK)
		ereport(WARNING,
				(errmsg("pg_raft: log.dat load failed in %s (status=%d); starting with empty log",
						state_dir, (int) st)));

	(void) pg_raft_core_restore(glue->core, meta.current_term, meta.voted_for,
								entries, entry_count);
	free(entries);

	publish_state(glue, now_ms);
	return glue;
}

void
pg_raft_glue_set_transport(PgRaftGlue *glue, PgRaftTransport *transport)
{
	if (glue != NULL)
		glue->transport = transport;
}

void
pg_raft_glue_destroy(PgRaftGlue *glue)
{
	if (glue == NULL)
		return;
	pg_raft_core_destroy(glue->core);
	free(glue);
}

void
pg_raft_glue_on_frame(int sender_id,
					  const PgRaftFrameHeader *hdr,
					  const uint8_t *payload,
					  void *ctx)
{
	PgRaftGlue *glue = (PgRaftGlue *) ctx;
	int64_t		now_ms = pg_raft_monotonic_ms();

	if (glue == NULL || glue->core == NULL || hdr == NULL)
		return;

	switch (hdr->type)
	{
		case PG_RAFT_FRAME_REQUEST_VOTE:
			{
				PgRaftVoteReq req;

				if (hdr->length < PG_RAFT_VOTE_REQ_WIRE_SIZE || payload == NULL)
					return;
				req.term = get_be64(payload + 0);
				req.candidate_id = (int32_t) get_be32(payload + 8);
				req.last_log_index = get_be64(payload + 12);
				req.last_log_term = get_be64(payload + 20);
				req.is_prevote = (payload[28] != 0);
				req.is_primary = (payload[29] != 0);
				req.timeline = get_be32(payload + 30);
				req.wal_lsn = get_be64(payload + 34);
				pg_raft_core_handle_vote_req(glue->core, sender_id, &req, now_ms);
				break;
			}
		case PG_RAFT_FRAME_REQUEST_VOTE_RESP:
			{
				PgRaftVoteResp resp;

				if (hdr->length < PG_RAFT_VOTE_RESP_WIRE_SIZE || payload == NULL)
					return;
				resp.term = get_be64(payload + 0);
				resp.vote_granted = (payload[8] != 0);
				resp.is_prevote = (payload[9] != 0);
				pg_raft_core_handle_vote_resp(glue->core, sender_id, &resp, now_ms);
				break;
			}
		case PG_RAFT_FRAME_APPEND_ENTRIES:
			{
				PgRaftAppendReq req;
				size_t		off = PG_RAFT_APPEND_HDR_WIRE_SIZE;

				if (hdr->length < PG_RAFT_APPEND_HDR_WIRE_SIZE || payload == NULL)
					return;

				memset(&req, 0, sizeof(req));
				req.term = get_be64(payload + 0);
				req.leader_id = (int32_t) get_be32(payload + 8);
				req.prev_log_index = get_be64(payload + 12);
				req.prev_log_term = get_be64(payload + 20);
				req.leader_commit = get_be64(payload + 28);
				req.entry_count = get_be32(payload + 36);
				if (req.entry_count > PG_RAFT_MAX_APPEND_BATCH)
					return;

				for (uint32_t i = 0; i < req.entry_count; i++)
				{
					PgRaftLogEntry *e = &req.entries[i];

					if (off + 20 > hdr->length)
						return;
					e->index = get_be64(payload + off);
					off += 8;
					e->term = get_be64(payload + off);
					off += 8;
					e->data_len = get_be32(payload + off);
					off += 4;
					if (e->data_len > PG_RAFT_LOG_DATA_MAX || off + e->data_len > hdr->length)
						return;
					if (e->data_len > 0)
					{
						memcpy(e->data, payload + off, e->data_len);
						off += e->data_len;
					}
				}
				pg_raft_core_handle_append_req(glue->core, sender_id, &req, now_ms);
				break;
			}
		case PG_RAFT_FRAME_APPEND_ENTRIES_RESP:
			{
				PgRaftAppendResp resp;

				if (hdr->length < PG_RAFT_APPEND_RESP_WIRE_SIZE || payload == NULL)
					return;
				resp.term = get_be64(payload + 0);
				resp.success = (payload[8] != 0);
				resp.match_index = get_be64(payload + 9);
				pg_raft_core_handle_append_resp(glue->core, sender_id, &resp, now_ms);
				break;
			}
		default:
			break;
	}
}

static void
trigger_fence(PgRaftGlue *glue, const char *reason, int64_t now_ms)
{
	PgRaftFenceMode mode = (PgRaftFenceMode) pg_raft_fence_mode;
	const char *action = (mode == PG_RAFT_FENCE_READ_ONLY)
		? "fence:read_only"
		: "fence:shutdown";
	char		errbuf[PG_RAFT_MSG_MAX];

	glue->fenced = true;
	errbuf[0] = '\0';

	/* Publish fence action to shmem & status.json before shutting down postmaster. */
	strlcpy(glue->last_action, action, sizeof(glue->last_action));
	strlcpy(glue->last_error, "", sizeof(glue->last_error));
	publish_state(glue, now_ms);

	if (!pg_raft_fence_primary(mode, reason, errbuf, sizeof(errbuf)))
		pg_raft_glue_set_action(glue, action, errbuf);
}

static int64_t
leader_lease_ms(const PgRaftGlue *glue)
{
	int64_t		lease = ((int64_t) glue->election_timeout_ms * 2) / 3;
	int64_t		min_lease = (int64_t) glue->heartbeat_ms * 3;

	if (lease < min_lease)
		lease = min_lease;
	if (lease >= glue->election_timeout_ms)
		lease = glue->election_timeout_ms - 50;
	if (lease < 100)
		lease = 100;
	return lease;
}

static void
reconcile_pg_role(PgRaftGlue *glue, int64_t now_ms)
{
	PgRaftRole	role = pg_raft_core_role(glue->core);
	uint64_t	term = pg_raft_core_term(glue->core);
	int32_t		leader_id = pg_raft_core_leader_id(glue->core);
	bool		in_rec = RecoveryInProgress();
	char		errbuf[PG_RAFT_MSG_MAX];
	char		actionbuf[PG_RAFT_MSG_MAX];

	if (in_rec != glue->last_in_recovery)
	{
		glue->last_in_recovery = in_rec;
		publish_state(glue, now_ms);
	}

	if (role == PG_RAFT_ROLE_LEADER)
	{
		int64_t		lease = leader_lease_ms(glue);

		glue->was_ever_leader = true;

		/*
		 * Leader lease guard: if quorum has not acknowledged AppendEntries
		 * within lease (< election_timeout_ms), step down and fence BEFORE
		 * the majority partition can elect a new primary.
		 */
		if (!pg_raft_core_quorum_alive(glue->core, now_ms, lease))
		{
			ereport(WARNING,
					(errmsg("pg_raft: node %d lost quorum lease (%lld ms) in term %llu; stepping down",
							glue->self_id,
							(long long) lease,
							(unsigned long long) term)));
			pg_raft_core_step_down(glue->core, now_ms);
			if (!in_rec && !glue->fenced)
				trigger_fence(glue, "leader_lease_expired", now_ms);
			return;
		}

		if (glue->proposed_primary_term != term)
		{
			PgRaftCommand cmd;
			uint8_t		wire[PG_RAFT_CMD_WIRE_SIZE];
			size_t		wire_len = 0;

			cmd.type = PG_RAFT_CMD_SET_PRIMARY;
			cmd.primary_node_id = glue->self_id;
			cmd.term = term;

			if (pg_raft_cmd_encode(&cmd, wire, sizeof(wire), &wire_len) &&
				pg_raft_core_propose(glue->core, wire, (uint32_t) wire_len, now_ms, NULL))
			{
				glue->proposed_primary_term = term;
			}
		}

		/* Act only after PRIMARY(self_id, term) has been committed by quorum. */
		if (glue->committed_primary_id == glue->self_id &&
			glue->committed_primary_term == term)
		{
			if (in_rec)
			{
				if (glue->promote_requested_term != term ||
					(now_ms - glue->promote_requested_ms) >= 2000)
				{
					errbuf[0] = '\0';
					glue->promote_requested_term = term;
					glue->promote_requested_ms = now_ms;
					if (pg_raft_action_promote(glue->self_id,
											   glue->peers,
											   glue->peer_count,
											   (PgRaftSyncMode) pg_raft_sync_mode,
											   term,
											   errbuf,
											   sizeof(errbuf)))
					{
						glue->applied_sync_mode = pg_raft_sync_mode;
						pg_raft_glue_set_action(glue, "promote", "");
					}
					else
					{
						pg_raft_glue_set_action(glue, "promote_failed", errbuf);
					}
				}
			}
			else if (glue->fenced ||
					 glue->applied_sync_mode != pg_raft_sync_mode ||
					 strcmp(glue->last_action, "primary") != 0)
			{
				glue->fenced = false;
				glue->following_leader_id = 0;
				errbuf[0] = '\0';
				if (pg_raft_action_configure_primary(glue->self_id,
													 glue->peers,
													 glue->peer_count,
													 (PgRaftSyncMode) pg_raft_sync_mode,
													 term,
													 true,
													 errbuf,
													 sizeof(errbuf)))
				{
					glue->applied_sync_mode = pg_raft_sync_mode;
					pg_raft_glue_set_action(glue, "primary", "");
				}
				else
				{
					pg_raft_glue_set_action(glue, "primary_conf_failed", errbuf);
				}
			}
		}
		return;
	}

	/*
	 * Non-leader running as a writable primary: fence if we stepped down from
	 * leadership or if another Raft leader is active.
	 */
	if (!in_rec && !glue->fenced)
	{
		if (glue->was_ever_leader)
		{
			trigger_fence(glue, "stepped_down", now_ms);
			return;
		}
		if (leader_id != 0 && leader_id != glue->self_id)
		{
			trigger_fence(glue, "other_leader_active", now_ms);
			return;
		}
	}

	if (role == PG_RAFT_ROLE_FOLLOWER &&
		glue->committed_primary_id > 0 &&
		glue->committed_primary_id != glue->self_id &&
		glue->committed_primary_term == term)
	{
		if (in_rec &&
			(glue->following_leader_id != glue->committed_primary_id ||
			 glue->following_term != term))
		{
			const char *leader_host = find_peer_host(glue, glue->committed_primary_id);
			const char *self_host = find_peer_host(glue, glue->self_id);

			errbuf[0] = '\0';
			if (pg_raft_action_follow(glue->committed_primary_id,
									  leader_host,
									  self_host,
									  term,
									  errbuf,
									  sizeof(errbuf)))
			{
				glue->following_leader_id = glue->committed_primary_id;
				glue->following_term = term;
				snprintf(actionbuf, sizeof(actionbuf), "follow:%s",
						 leader_host ? leader_host : "unknown");
				pg_raft_glue_set_action(glue, actionbuf, "");
			}
			else
			{
				pg_raft_glue_set_action(glue, "follow_failed", errbuf);
			}
		}
	}
}

void
pg_raft_glue_tick(PgRaftGlue *glue, int64_t now_ms)
{
	if (glue == NULL || glue->core == NULL)
		return;

	pg_raft_core_tick(glue->core, now_ms);
	reconcile_pg_role(glue, now_ms);

	if (now_ms - glue->last_status_flush_ms >= PG_RAFT_STATUS_FLUSH_MS)
		publish_state(glue, now_ms);
}

void
pg_raft_glue_reload_timings(PgRaftGlue *glue,
							int election_timeout_ms,
							int heartbeat_ms)
{
	if (glue != NULL && glue->core != NULL)
	{
		glue->election_timeout_ms = election_timeout_ms;
		glue->heartbeat_ms = heartbeat_ms;
		pg_raft_core_set_timings(glue->core, election_timeout_ms, heartbeat_ms);
	}
}

PgRaftCore *
pg_raft_glue_core(PgRaftGlue *glue)
{
	return (glue != NULL) ? glue->core : NULL;
}

void
pg_raft_glue_set_action(PgRaftGlue *glue, const char *action, const char *err)
{
	if (glue == NULL)
		return;
	if (action != NULL)
		strlcpy(glue->last_action, action, sizeof(glue->last_action));
	if (err != NULL)
		strlcpy(glue->last_error, err, sizeof(glue->last_error));
	publish_state(glue, pg_raft_monotonic_ms());
}

void
pg_raft_glue_publish_status(PgRaftGlue *glue, int64_t now_ms)
{
	if (glue != NULL)
		publish_state(glue, now_ms);
}

bool
pg_raft_glue_is_healthy_primary(const PgRaftGlue *glue)
{
	uint64_t	term;

	if (glue == NULL || glue->core == NULL || glue->fenced)
		return false;

	if (pg_raft_core_role(glue->core) != PG_RAFT_ROLE_LEADER)
		return false;

	if (RecoveryInProgress())
		return false;

	term = pg_raft_core_term(glue->core);
	if (glue->committed_primary_id != glue->self_id ||
		glue->committed_primary_term != term)
		return false;

	return pg_raft_core_quorum_alive(glue->core,
									 pg_raft_monotonic_ms(),
									 leader_lease_ms(glue));
}
