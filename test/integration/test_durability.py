"""Phase 9 integration tests: quorum synchronous replication durability guard."""

from __future__ import annotations

import threading
import time

import psycopg

from cluster import (
    NODE_IDS,
    execute,
    kill_node,
    query_one,
    start_node,
    wait_for_single_leader,
    wait_for_sql_ready,
)


def _connect_primary_proxy(timeout: float = 2.0) -> psycopg.Connection[object]:
    return psycopg.connect(
        host="127.0.0.1",
        port=5000,
        user="postgres",
        password="postgres",
        dbname="postgres",
        connect_timeout=int(max(1, timeout)),
        autocommit=True,
    )


def _wait_sync_standby_names(node: str, expected_prefix: str, timeout_s: float = 10.0) -> str:
    deadline = time.monotonic() + timeout_s
    last = ""
    while time.monotonic() < deadline:
        row = query_one(node, "SHOW synchronous_standby_names;")
        if row is not None:
            last = str(row[0])
            if last.startswith(expected_prefix):
                return last
        time.sleep(0.2)
    raise TimeoutError(
        f"{node} synchronous_standby_names did not reach '{expected_prefix}...' "
        f"(last='{last}')"
    )


def test_quorum_sync_mode_zero_acknowledged_commit_loss(fresh_cluster: list[str]) -> None:
    nodes = fresh_cluster
    leader, statuses = wait_for_single_leader(nodes, timeout_s=15.0)
    assert leader == "pg1"
    first_term = statuses[leader].term

    # Enable quorum sync mode on all 3 nodes dynamically via ALTER SYSTEM + reload.
    for node in nodes:
        execute(node, "ALTER SYSTEM SET pg_raft.sync_mode = 'quorum';")
        execute(node, "SELECT pg_reload_conf();")

    sync_names = _wait_sync_standby_names("pg1", "ANY 1 (")
    assert "pg2" in sync_names and "pg3" in sync_names

    # Wait until HAProxy :5000 is routing to pg1 and create the counter table.
    deadline = time.monotonic() + 15.0
    while time.monotonic() < deadline:
        try:
            with _connect_primary_proxy() as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        "CREATE TABLE IF NOT EXISTS durability_counter("
                        "seq int PRIMARY KEY, writer_node int);"
                    )
                    break
        except Exception:
            time.sleep(0.2)

    acked_seqs: set[int] = set()
    acked_by_new_leader: list[int] = []
    stop_event = threading.Event()
    seq = 1

    def commit_loop() -> None:
        nonlocal seq
        while not stop_event.is_set():
            try:
                with _connect_primary_proxy(timeout=1.5) as conn:
                    with conn.cursor() as cur:
                        while not stop_event.is_set():
                            cur.execute(
                                "INSERT INTO durability_counter(seq, writer_node) "
                                "SELECT %s, (SELECT node_id FROM raft.status()) "
                                "RETURNING writer_node;",
                                (seq,),
                            )
                            row = cur.fetchone()
                            if row is not None:
                                acked_seqs.add(seq)
                                if int(row[0]) != NODE_IDS["pg1"]:
                                    acked_by_new_leader.append(seq)
                                seq += 1
                            time.sleep(0.03)
            except Exception:
                time.sleep(0.1)

    t = threading.Thread(target=commit_loop, daemon=True)
    t.start()
    try:
        # Accumulate >= 30 acknowledged synchronous commits on pg1.
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline and len(acked_seqs) < 30:
            time.sleep(0.1)
        assert len(acked_seqs) >= 30, f"Expected >= 30 acked commits on pg1, got {len(acked_seqs)}"

        # Hard-kill pg1 mid-commit-stream.
        kill_node("pg1")

        # Wait for new leader promotion and >= 15 more acknowledged commits via :5000.
        deadline = time.monotonic() + 20.0
        while time.monotonic() < deadline and len(acked_by_new_leader) < 15:
            time.sleep(0.1)
    finally:
        stop_event.set()
        t.join(timeout=5.0)

    assert len(acked_by_new_leader) >= 15, (
        f"Writer did not resume on new primary in quorum mode: {len(acked_by_new_leader)} commits"
    )

    new_leader, _ = wait_for_single_leader(
        ["pg2", "pg3"],
        timeout_s=10.0,
        min_term=first_term + 1,
        exclude_node_id=NODE_IDS["pg1"],
    )

    # Confirm the new primary ALSO enforced synchronous_standby_names = 'ANY 1 (...)'.
    new_sync_names = _wait_sync_standby_names(new_leader, "ANY 1 (")
    assert "pg1" in new_sync_names

    # Verify ZERO acknowledged commits were lost on the new primary!
    with _connect_primary_proxy() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT seq FROM durability_counter;")
            present_seqs = {int(r[0]) for r in cur.fetchall()}

    missing = sorted(acked_seqs - present_seqs)
    assert not missing, (
        f"DURABILITY VIOLATION: lost {len(missing)} acknowledged commits after failover: "
        f"{missing[:20]} (total acked={len(acked_seqs)}, present={len(present_seqs)})"
    )

    # Restart pg1 -> automatic pg_rewind rejoin -> pg1 converges to the exact same dataset.
    start_node("pg1")
    wait_for_sql_ready(["pg1"], timeout_s=30.0)
    deadline = time.monotonic() + 20.0
    pg1_count = 0
    while time.monotonic() < deadline:
        row = query_one("pg1", "SELECT count(*) FROM durability_counter;")
        if row is not None:
            pg1_count = int(row[0])
            if pg1_count == len(present_seqs):
                break
        time.sleep(0.25)
    assert pg1_count == len(present_seqs), (
        f"Rejoined pg1 row count mismatch: {pg1_count} != {len(present_seqs)}"
    )
