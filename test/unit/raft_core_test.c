#include <assert.h>
#include <stdio.h>
#include <string.h>

#include "raft_core.h"

#define SIM_NODES 3

typedef struct SimCluster SimCluster;

typedef struct SimNode
{
	SimCluster *cluster;
	int			id;
	bool		alive;
	bool		partitioned;
	PgRaftCore *core;
	uint64_t	applied_count;
} SimNode;

struct SimCluster
{
	SimNode		nodes[SIM_NODES];
	int64_t		now_ms;
};

static SimNode *
find_sim_node(SimCluster *c, int id)
{
	for (int i = 0; i < SIM_NODES; i++)
	{
		if (c->nodes[i].id == id)
			return &c->nodes[i];
	}
	return NULL;
}

static bool
can_deliver(const SimNode *src, const SimNode *dst)
{
	return dst != NULL && dst->alive && !src->partitioned && !dst->partitioned;
}

static void
sim_send_vote_req(int dest_id, const PgRaftVoteReq *req, void *ctx)
{
	SimNode    *src = (SimNode *) ctx;
	SimNode    *dst = find_sim_node(src->cluster, dest_id);

	if (can_deliver(src, dst))
		pg_raft_core_handle_vote_req(dst->core, src->id, req, src->cluster->now_ms);
}

static void
sim_send_vote_resp(int dest_id, const PgRaftVoteResp *resp, void *ctx)
{
	SimNode    *src = (SimNode *) ctx;
	SimNode    *dst = find_sim_node(src->cluster, dest_id);

	if (can_deliver(src, dst))
		pg_raft_core_handle_vote_resp(dst->core, src->id, resp, src->cluster->now_ms);
}

static void
sim_send_append_req(int dest_id, const PgRaftAppendReq *req, void *ctx)
{
	SimNode    *src = (SimNode *) ctx;
	SimNode    *dst = find_sim_node(src->cluster, dest_id);

	if (can_deliver(src, dst))
		pg_raft_core_handle_append_req(dst->core, src->id, req, src->cluster->now_ms);
}

static void
sim_send_append_resp(int dest_id, const PgRaftAppendResp *resp, void *ctx)
{
	SimNode    *src = (SimNode *) ctx;
	SimNode    *dst = find_sim_node(src->cluster, dest_id);

	if (can_deliver(src, dst))
		pg_raft_core_handle_append_resp(dst->core, src->id, resp, src->cluster->now_ms);
}

static void
sim_on_apply(const PgRaftLogEntry *entry, void *ctx)
{
	SimNode    *node = (SimNode *) ctx;

	(void) entry;
	node->applied_count++;
}

static int
count_leaders(SimCluster *c, int *out_leader_id)
{
	int			leaders = 0;

	if (out_leader_id != NULL)
		*out_leader_id = 0;

	for (int i = 0; i < SIM_NODES; i++)
	{
		if (c->nodes[i].alive && pg_raft_core_role(c->nodes[i].core) == PG_RAFT_ROLE_LEADER)
		{
			leaders++;
			if (out_leader_id != NULL)
				*out_leader_id = c->nodes[i].id;
		}
	}
	return leaders;
}

static void
step_cluster(SimCluster *c, int64_t delta_ms)
{
	c->now_ms += delta_ms;
	for (int i = 0; i < SIM_NODES; i++)
	{
		if (c->nodes[i].alive)
			pg_raft_core_tick(c->nodes[i].core, c->now_ms);
	}
}

int
main(void)
{
	SimCluster	cluster;
	int			peer_ids[SIM_NODES] = {1, 2, 3};
	PgRaftCallbacks cb;
	int			leader_id = 0;
	int			new_leader_id = 0;
	uint64_t	first_term;
	uint64_t	proposed_idx = 0;

	memset(&cluster, 0, sizeof(cluster));
	cluster.now_ms = 1000;

	memset(&cb, 0, sizeof(cb));
	cb.send_vote_req = sim_send_vote_req;
	cb.send_vote_resp = sim_send_vote_resp;
	cb.send_append_req = sim_send_append_req;
	cb.send_append_resp = sim_send_append_resp;
	cb.on_apply = sim_on_apply;

	for (int i = 0; i < SIM_NODES; i++)
	{
		cluster.nodes[i].cluster = &cluster;
		cluster.nodes[i].id = peer_ids[i];
		cluster.nodes[i].alive = true;
		cluster.nodes[i].core = pg_raft_core_create(peer_ids[i], peer_ids, SIM_NODES,
													500, 100, cluster.now_ms,
													&cb, &cluster.nodes[i]);
		assert(cluster.nodes[i].core != NULL);
	}

	/* Run ticks until a single leader is elected. */
	for (int step = 0; step < 60 && count_leaders(&cluster, &leader_id) == 0; step++)
		step_cluster(&cluster, 50);

	assert(count_leaders(&cluster, &leader_id) == 1);
	assert(leader_id >= 1 && leader_id <= 3);
	first_term = pg_raft_core_term(find_sim_node(&cluster, leader_id)->core);
	assert(first_term >= 1);

	/* Propose a log entry and verify commit + apply across all 3 nodes. */
	assert(pg_raft_core_propose(find_sim_node(&cluster, leader_id)->core,
								(const uint8_t *) "PRIMARY", 7, cluster.now_ms,
								&proposed_idx));
	assert(proposed_idx == 1);
	step_cluster(&cluster, 150);

	for (int i = 0; i < SIM_NODES; i++)
	{
		assert(pg_raft_core_commit_index(cluster.nodes[i].core) == 1);
		assert(cluster.nodes[i].applied_count == 1);
	}

	/* Kill current leader and verify remaining 2 nodes elect a new leader with higher term. */
	find_sim_node(&cluster, leader_id)->alive = false;
	for (int step = 0; step < 60 && count_leaders(&cluster, &new_leader_id) == 0; step++)
		step_cluster(&cluster, 50);

	assert(count_leaders(&cluster, &new_leader_id) == 1);
	assert(new_leader_id != leader_id);
	assert(pg_raft_core_term(find_sim_node(&cluster, new_leader_id)->core) > first_term);

	/* Verify quorum lease check on the new leader. */
	step_cluster(&cluster, 100);
	assert(pg_raft_core_quorum_alive(find_sim_node(&cluster, new_leader_id)->core,
									 cluster.now_ms, 400));

	/* Isolate new leader -> lease expires. */
	for (int i = 0; i < SIM_NODES; i++)
	{
		if (cluster.nodes[i].id != new_leader_id)
			cluster.nodes[i].alive = false;
	}
	step_cluster(&cluster, 500);
	assert(!pg_raft_core_quorum_alive(find_sim_node(&cluster, new_leader_id)->core,
									  cluster.now_ms, 400));

	for (int i = 0; i < SIM_NODES; i++)
		pg_raft_core_destroy(cluster.nodes[i].core);

	/* Test Pre-Vote: a partitioned follower rejoining must not increment term or disrupt leader. */
	memset(&cluster, 0, sizeof(cluster));
	cluster.now_ms = 5000;
	for (int i = 0; i < SIM_NODES; i++)
	{
		cluster.nodes[i].cluster = &cluster;
		cluster.nodes[i].id = peer_ids[i];
		cluster.nodes[i].alive = true;
		cluster.nodes[i].core = pg_raft_core_create(peer_ids[i], peer_ids, SIM_NODES,
													500, 100, cluster.now_ms,
													&cb, &cluster.nodes[i]);
		pg_raft_core_set_prevote(cluster.nodes[i].core, true);
	}

	for (int step = 0; step < 60 && count_leaders(&cluster, &leader_id) == 0; step++)
		step_cluster(&cluster, 50);
	assert(count_leaders(&cluster, &leader_id) == 1);
	first_term = pg_raft_core_term(find_sim_node(&cluster, leader_id)->core);

	int			isolated_id = (leader_id == 1) ? 2 : 1;

	/* Partition isolated_id while leader + remaining follower keep exchanging heartbeats. */
	find_sim_node(&cluster, isolated_id)->partitioned = true;
	for (int step = 0; step < 50; step++)
		step_cluster(&cluster, 50);

	/* Isolated node must NOT have incremented its term during Pre-Vote! */
	assert(pg_raft_core_term(find_sim_node(&cluster, isolated_id)->core) == first_term);

	/* Heal partition: leader and term must remain unchanged! */
	find_sim_node(&cluster, isolated_id)->partitioned = false;
	for (int step = 0; step < 10; step++)
		step_cluster(&cluster, 50);

	assert(count_leaders(&cluster, &new_leader_id) == 1);
	assert(new_leader_id == leader_id);
	assert(pg_raft_core_term(find_sim_node(&cluster, leader_id)->core) == first_term);

	for (int i = 0; i < SIM_NODES; i++)
		pg_raft_core_destroy(cluster.nodes[i].core);

	printf("PASS: raft_core_test\n");
	return 0;
}
