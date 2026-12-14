"""Phase 3 integration tests: Raft leader election and durable state."""

from __future__ import annotations

import time

from cluster import (
    NODE_IDS,
    read_status_json,
    restart_node,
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

    new_leader, new_statuses = wait_for_single_leader(
        survivors,
        timeout_s=8.0,
        min_term=first_term + 1,
        exclude_node_id=NODE_IDS[leader],
    )
    elapsed = time.monotonic() - t0
    assert new_leader != leader
    assert new_statuses[new_leader].term > first_term
    assert elapsed < 6.0, f"Re-election took too long: {elapsed:.2f}s"

    # 3. Term persists across a restart of a surviving standby node.
    follower = [n for n in survivors if n != new_leader][0]
    term_before_restart = new_statuses[follower].term
    restart_node(follower)
    wait_for_sql_ready([follower], timeout_s=20.0)

    after_leader, after_statuses = wait_for_single_leader(
        survivors,
        timeout_s=10.0,
        min_term=term_before_restart,
    )
    assert after_leader in survivors
    assert after_statuses[follower].term >= term_before_restart
