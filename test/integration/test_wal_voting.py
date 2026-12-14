"""Phase 4 integration tests: WAL-aware voting, bootstrap priority, and pre-vote."""

from __future__ import annotations

import time

from cluster import (
    NODE_IDS,
    execute,
    get_raft_status,
    query_one,
    run_cmd,
    stop_node,
    wait_for_single_leader,
)

COMPOSE_NETWORK = "postgresql-raft-extension_pg_raft_net"


def _replay_lsn_diff(node_a: str, node_b: str) -> int:
    row_a = query_one(node_a, "SELECT pg_last_wal_replay_lsn()::text;")
    row_b = query_one(node_b, "SELECT pg_last_wal_replay_lsn()::text;")
    assert row_a is not None and row_b is not None
    diff_row = query_one(
        node_a,
        f"SELECT pg_wal_lsn_diff('{row_a[0]}'::pg_lsn, '{row_b[0]}'::pg_lsn)::bigint;",
    )
    assert diff_row is not None
    return int(diff_row[0])


def test_fresh_cluster_elects_primary_and_rejects_lagging_standby(fresh_cluster: list[str]) -> None:
    nodes = fresh_cluster

    # 1. On fresh cluster start, pg1 (the primary) must become Raft leader.
    leader, statuses = wait_for_single_leader(nodes, timeout_s=15.0)
    assert leader == "pg1", f"Expected bootstrap primary pg1 to become leader, got {leader}"
    term_before = statuses["pg1"].term

    # 2. Pre-vote check: isolate follower pg3 for >2x election_timeout_ms;
    #    rejoining must NOT disrupt pg1 or inflate the cluster term.
    run_cmd(["docker", "network", "disconnect", COMPOSE_NETWORK, "pg3"])
    try:
        time.sleep(3.5)
        st_pg1 = get_raft_status("pg1")
        st_pg2 = get_raft_status("pg2")
        assert st_pg1.role == "leader"
        assert st_pg1.term == term_before
        assert st_pg2.leader_id == NODE_IDS["pg1"]
        assert st_pg2.term == term_before
    finally:
        run_cmd(["docker", "network", "connect", COMPOSE_NETWORK, "pg3"])

    time.sleep(1.5)
    after_heal_leader, after_heal = wait_for_single_leader(nodes, timeout_s=10.0)
    assert after_heal_leader == "pg1"
    assert after_heal["pg1"].term == term_before, (
        f"Pre-vote failed: term jumped from {term_before} to {after_heal['pg1'].term}"
    )

    # 3. Lagging standby test: pause WAL replay on pg3, write WAL on pg1,
    #    verify pg2 is strictly ahead of pg3, kill/stop pg1 -> pg2 MUST win!
    execute("pg3", "SELECT pg_wal_replay_pause();")
    execute(
        "pg1",
        "CREATE TABLE IF NOT EXISTS wal_vote_test(id serial PRIMARY KEY, payload text);"
        "INSERT INTO wal_vote_test(payload) SELECT repeat('x', 200) FROM generate_series(1, 500);",
    )

    deadline = time.monotonic() + 10.0
    while time.monotonic() < deadline:
        if _replay_lsn_diff("pg2", "pg3") > 0:
            break
        time.sleep(0.2)
    assert _replay_lsn_diff("pg2", "pg3") > 0, "pg2 did not advance ahead of paused pg3"

    stop_node("pg1")

    new_leader, new_statuses = wait_for_single_leader(
        ["pg2", "pg3"],
        timeout_s=10.0,
        min_term=term_before + 1,
        exclude_node_id=NODE_IDS["pg1"],
    )
    assert new_leader == "pg2", (
        f"Lagging standby pg3 must never win election; statuses={new_statuses}"
    )
