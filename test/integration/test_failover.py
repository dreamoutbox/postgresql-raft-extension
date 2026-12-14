"""Phase 5 integration tests: promote on leadership and follow on leader change."""

from __future__ import annotations

import os
import time

from cluster import (
    NODE_IDS,
    NODE_PORTS,
    ROOT_DIR,
    compose_up,
    ensure_extension,
    execute,
    is_in_recovery,
    kill_node,
    query_one,
    read_status_json,
    reset_cluster,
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


def _wait_for_streaming_standby(primary: str, standby: str, timeout_s: float = 15.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            row = query_one(
                primary,
                f"SELECT state FROM pg_stat_replication WHERE application_name = '{standby}';",
            )
            if row is not None and row[0] == "streaming":
                return
        except Exception:
            pass
        time.sleep(0.2)
    raise TimeoutError(f"Standby {standby} did not stream from {primary} within {timeout_s}s")


def _wait_for_row(node: str, tag: str, timeout_s: float = 10.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            row = query_one(node, f"SELECT count(*) FROM failover_items WHERE tag = '{tag}';")
            if row is not None and int(row[0]) == 1:
                return
        except Exception:
            pass
        time.sleep(0.2)
    raise TimeoutError(f"Row '{tag}' did not replicate to {node} within {timeout_s}s")


def _run_one_failover_cycle(iteration: int, build: bool) -> None:
    nodes = list(NODE_PORTS.keys())
    reset_cluster()
    compose_up(build=build)
    try:
        wait_for_sql_ready(nodes, timeout_s=45.0)
        ensure_extension(primary="pg1", nodes=nodes, timeout_s=20.0)

        leader, statuses = wait_for_single_leader(nodes, timeout_s=15.0)
        assert leader == "pg1"
        first_term = statuses[leader].term

        execute(
            "pg1",
            "CREATE TABLE IF NOT EXISTS failover_items(id serial PRIMARY KEY, tag text);"
            f"INSERT INTO failover_items(tag) VALUES ('before_{iteration}');",
        )
        _wait_for_row("pg2", f"before_{iteration}")
        _wait_for_row("pg3", f"before_{iteration}")

        # Hard-kill the primary container (SIGKILL).
        kill_node("pg1")

        survivors = ["pg2", "pg3"]
        new_leader, _ = wait_for_single_leader(
            survivors,
            timeout_s=10.0,
            min_term=first_term + 1,
            exclude_node_id=NODE_IDS["pg1"],
        )
        standby = [n for n in survivors if n != new_leader][0]

        _wait_for_promoted(new_leader, timeout_s=10.0)
        assert is_in_recovery(standby), f"{standby} must remain a standby"

        # Inspect host-mounted pg_raft.conf on the surviving standby.
        standby_num = NODE_IDS[standby]
        conf_path = ROOT_DIR / "cluster" / f"node{standby_num}" / "conf" / "pg_raft.conf"
        conf_deadline = time.monotonic() + 5.0
        conf_text = ""
        while time.monotonic() < conf_deadline:
            if conf_path.exists():
                conf_text = conf_path.read_text(encoding="utf-8")
                if f"host={new_leader}" in conf_text:
                    break
            time.sleep(0.1)
        assert f"host={new_leader}" in conf_text, f"Expected host={new_leader} in {conf_text}"
        assert "recovery_target_timeline = 'latest'" in conf_text

        _wait_for_streaming_standby(new_leader, standby, timeout_s=15.0)

        # Write on the promoted primary and verify replication to the surviving standby.
        execute(new_leader, f"INSERT INTO failover_items(tag) VALUES ('after_{iteration}');")
        _wait_for_row(standby, f"after_{iteration}")

        leader_json = read_status_json(new_leader)
        standby_json = read_status_json(standby)
        assert leader_json["role"] == "leader"
        assert leader_json["in_recovery"] is False
        assert leader_json["last_error"] == ""
        assert standby_json["last_action"] == f"follow:{new_leader}"
    finally:
        reset_cluster()


def test_kill_leader_failover_repeated() -> None:
    iterations = int(os.environ.get("PG_RAFT_FAILOVER_ITERS", "10"))
    for i in range(1, iterations + 1):
        _run_one_failover_cycle(iteration=i, build=(i == 1))
