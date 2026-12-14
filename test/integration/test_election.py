"""Phase 3 integration tests: Raft leader election and durable state."""

from __future__ import annotations

import time

from cluster import (
    NODE_IDS,
    read_status_json,
    restart_node,
    start_node,
    stop_node,
    wait_for_single_leader,
    wait_for_sql_ready,
)


def test_single_leader_failover_and_term_persistence(fresh_cluster: list[str]) -> None:
    nodes = fresh_cluster

    # 1. All 3 nodes converge on exactly one leader and matching status.json.
    leader, statuses = wait_for_single_leader(nodes, timeout_s=15.0)
    first_term = statuses[leader].term
    assert first_term >= 1

    for node in nodes:
        disk = read_status_json(node)
        sql = statuses[node]
        assert disk["node_id"] == sql.node_id
        assert disk["role"] == sql.role
        assert disk["term"] == sql.term
        assert disk["leader_id"] == sql.leader_id

    # 2. Stop the current leader -> surviving 2 nodes elect a new leader quickly.
    survivors = [n for n in nodes if n != leader]
    t0 = time.monotonic()
    stop_node(leader)

    # Election timeout is 1500ms; 2 * election_timeout is 3.0s (+ container stop overhead).
    new_leader, new_statuses = wait_for_single_leader(
        survivors,
        timeout_s=8.0,
        min_term=first_term + 1,
        exclude_node_id=NODE_IDS[leader],
    )
    elapsed = time.monotonic() - t0
    assert new_leader != leader
    assert new_statuses[new_leader].term > first_term
    # Container stop itself takes ~0.5-1s; re-election itself should finish within ~2x election timeout.
    assert elapsed < 6.0, f"Re-election took too long: {elapsed:.2f}s"

    # 3. Restart the stopped node -> rejoins as follower on the new term.
    start_node(leader)
    wait_for_sql_ready([leader], timeout_s=20.0)
    rejoined_leader, all_statuses = wait_for_single_leader(
        nodes,
        timeout_s=10.0,
        min_term=new_statuses[new_leader].term,
    )
    assert all_statuses[leader].term >= new_statuses[new_leader].term
    assert rejoined_leader in nodes

    # 4. Term persists across a full cluster restart of the leader.
    term_before_restart = all_statuses[rejoined_leader].term
    restart_node(rejoined_leader)
    wait_for_sql_ready([rejoined_leader], timeout_s=20.0)
    _, after_restart = wait_for_single_leader(
        nodes,
        timeout_s=10.0,
        min_term=term_before_restart,
    )
    assert after_restart[rejoined_leader].term >= term_before_restart
