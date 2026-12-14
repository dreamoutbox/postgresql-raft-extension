"""Phase 7 integration tests: automatic rejoin of former primary via pg_rewind."""

from __future__ import annotations

import time

from cluster import (
    NODE_IDS,
    execute,
    is_in_recovery,
    kill_node,
    query_one,
    run_cmd,
    start_node,
    wait_for_single_leader,
    wait_for_sql_ready,
)


def _wait_for_promoted(node: str, timeout_s: float = 15.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            if not is_in_recovery(node):
                return
        except Exception:
            pass
        time.sleep(0.2)
    raise TimeoutError(f"{node} did not finish promotion within {timeout_s}s")


def _wait_for_wal_receiver_streaming(standby: str, expected_host: str, timeout_s: float = 25.0) -> None:
    deadline = time.monotonic() + timeout_s
    last_row = None
    while time.monotonic() < deadline:
        try:
            row = query_one(
                standby,
                "SELECT status, sender_host FROM pg_stat_wal_receiver;",
            )
            last_row = row
            if row is not None and row[0] == "streaming" and row[1] == expected_host:
                return
        except Exception:
            pass
        time.sleep(0.3)
    raise TimeoutError(
        f"{standby} wal_receiver did not stream from {expected_host} within {timeout_s}s "
        f"(last_row={last_row})"
    )


def _wait_for_tags(node: str, expected_tags: list[str], timeout_s: float = 15.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            row = query_one(node, "SELECT array_agg(tag ORDER BY tag) FROM rejoin_items;")
            if row is not None and row[0] == sorted(expected_tags):
                return
        except Exception:
            pass
        time.sleep(0.25)
    raise TimeoutError(f"{node} did not replicate tags {expected_tags} within {timeout_s}s")


def test_kill_leader_and_automatic_rejoin(fresh_cluster: list[str]) -> None:
    nodes = fresh_cluster
    leader, statuses = wait_for_single_leader(nodes, timeout_s=15.0)
    assert leader == "pg1"
    first_term = statuses[leader].term

    execute(
        "pg1",
        "CREATE TABLE IF NOT EXISTS rejoin_items(id serial PRIMARY KEY, tag text);"
        "INSERT INTO rejoin_items(tag) VALUES ('t1_before_kill');",
    )
    _wait_for_tags("pg2", ["t1_before_kill"])
    _wait_for_tags("pg3", ["t1_before_kill"])

    # Hard-kill pg1 so its PGDATA is dirty and requires crash recovery + pg_rewind.
    kill_node("pg1")

    survivors = ["pg2", "pg3"]
    new_leader, new_statuses = wait_for_single_leader(
        survivors,
        timeout_s=10.0,
        min_term=first_term + 1,
        exclude_node_id=NODE_IDS["pg1"],
    )
    _wait_for_promoted(new_leader, timeout_s=10.0)

    # Write on the new primary so timelines diverge.
    execute(
        new_leader,
        "INSERT INTO rejoin_items(tag) VALUES ('t2_after_kill_1'), ('t2_after_kill_2');",
    )

    # Restart old leader pg1 -> entrypoint must automatically find leader, pg_rewind, and join as standby.
    start_node("pg1")
    wait_for_sql_ready(["pg1"], timeout_s=30.0)

    assert is_in_recovery("pg1"), "Rejoined old leader pg1 must be in recovery (standby)"
    _wait_for_wal_receiver_streaming("pg1", new_leader, timeout_s=20.0)
    _wait_for_tags("pg1", ["t1_before_kill", "t2_after_kill_1", "t2_after_kill_2"])

    # Confirm all 3 nodes agree on the Raft leader and pg1 is follower.
    agreed_leader, all_statuses = wait_for_single_leader(
        nodes,
        timeout_s=10.0,
        min_term=new_statuses[new_leader].term,
    )
    assert agreed_leader == new_leader
    assert all_statuses["pg1"].role == "follower"
    assert all_statuses["pg1"].leader_id == NODE_IDS[new_leader]


def test_partitioned_leader_waits_and_auto_rejoins_after_heal(fresh_cluster: list[str]) -> None:
    nodes = fresh_cluster
    leader, statuses = wait_for_single_leader(nodes, timeout_s=15.0)
    assert leader == "pg1"
    first_term = statuses[leader].term

    execute(
        "pg1",
        "CREATE TABLE IF NOT EXISTS rejoin_items(id serial PRIMARY KEY, tag text);"
        "INSERT INTO rejoin_items(tag) VALUES ('before_partition');",
    )
    _wait_for_tags("pg2", ["before_partition"])
    _wait_for_tags("pg3", ["before_partition"])

    run_cmd(["./scripts/partition.sh", "isolate", "pg1"])
    try:
        survivors = ["pg2", "pg3"]
        new_leader, _ = wait_for_single_leader(
            survivors,
            timeout_s=10.0,
            min_term=first_term + 1,
            exclude_node_id=NODE_IDS["pg1"],
        )
        _wait_for_promoted(new_leader, timeout_s=10.0)

        execute(new_leader, "INSERT INTO rejoin_items(tag) VALUES ('during_partition');")
    finally:
        run_cmd(["./scripts/partition.sh", "heal", "pg1"], check=False)

    # After heal, pg1's entrypoint wait loop finds new_leader, rewinds, and joins as streaming standby.
    wait_for_sql_ready(["pg1"], timeout_s=35.0)
    assert is_in_recovery("pg1")
    _wait_for_wal_receiver_streaming("pg1", new_leader, timeout_s=20.0)
    _wait_for_tags("pg1", ["before_partition", "during_partition"])


def test_double_kill_auto_recovers(fresh_cluster: list[str]) -> None:
    nodes = fresh_cluster
    leader1, statuses1 = wait_for_single_leader(nodes, timeout_s=15.0)
    assert leader1 == "pg1"

    execute(
        "pg1",
        "CREATE TABLE IF NOT EXISTS rejoin_items(id serial PRIMARY KEY, tag text);"
        "INSERT INTO rejoin_items(tag) VALUES ('double_kill_1');",
    )
    _wait_for_tags("pg2", ["double_kill_1"])
    _wait_for_tags("pg3", ["double_kill_1"])

    # Kill first leader, wait for second leader to promote.
    kill_node("pg1")
    leader2, _ = wait_for_single_leader(
        ["pg2", "pg3"],
        timeout_s=10.0,
        min_term=statuses1["pg1"].term + 1,
        exclude_node_id=NODE_IDS["pg1"],
    )
    _wait_for_promoted(leader2, timeout_s=10.0)
    execute(leader2, "INSERT INTO rejoin_items(tag) VALUES ('double_kill_2');")

    # Kill second leader BEFORE first leader comes back (leaving only 1 standby running).
    kill_node(leader2)

    # Start both killed leaders back -> must break deadlock automatically without manual steps!
    start_node("pg1")
    start_node(leader2)

    wait_for_sql_ready(nodes, timeout_s=45.0)
    final_leader, _ = wait_for_single_leader(nodes, timeout_s=25.0)
    _wait_for_promoted(final_leader, timeout_s=15.0)

    # Ensure final leader is writable (read-only recovery guard cleared) and standbys stream.
    execute(final_leader, "INSERT INTO rejoin_items(tag) VALUES ('double_kill_3');")
    for n in nodes:
        if n != final_leader:
            _wait_for_wal_receiver_streaming(n, final_leader, timeout_s=25.0)
            _wait_for_tags(
                n,
                ["double_kill_1", "double_kill_2", "double_kill_3"],
                timeout_s=15.0,
            )
