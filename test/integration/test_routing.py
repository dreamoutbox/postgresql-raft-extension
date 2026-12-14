"""Phase 8 integration tests: HTTP health endpoints and HAProxy client routing."""

from __future__ import annotations

import json
import threading
import time
import urllib.error
import urllib.request

import psycopg

from cluster import (
    NODE_IDS,
    kill_node,
    wait_for_single_leader,
)

HTTP_PORTS = {
    "pg1": 18001,
    "pg2": 18002,
    "pg3": 18003,
}


def _http_get(node: str, path: str) -> tuple[int, dict[str, object]]:
    url = f"http://127.0.0.1:{HTTP_PORTS[node]}{path}"
    try:
        with urllib.request.urlopen(url, timeout=2.0) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as err:
        return err.code, json.loads(err.read().decode("utf-8"))


def _connect_proxy(port: int, timeout: float = 2.0) -> psycopg.Connection[object]:
    return psycopg.connect(
        host="127.0.0.1",
        port=port,
        user="postgres",
        password="postgres",
        dbname="postgres",
        connect_timeout=int(max(1, timeout)),
        autocommit=True,
    )


def _wait_proxy_ready(port: int, expect_in_recovery: bool, timeout_s: float = 15.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with _connect_proxy(port) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT pg_is_in_recovery();")
                    row = cur.fetchone()
                    if row is not None and bool(row[0]) is expect_in_recovery:
                        return
        except Exception:
            pass
        time.sleep(0.2)
    raise TimeoutError(f"Proxy port {port} did not route to in_recovery={expect_in_recovery}")


def test_http_health_and_haproxy_continuous_writes_across_failover(
    fresh_cluster: list[str],
) -> None:
    nodes = fresh_cluster
    leader, statuses = wait_for_single_leader(nodes, timeout_s=15.0)
    assert leader == "pg1"
    first_term = statuses[leader].term

    # 1. Verify HTTP endpoints directly on all 3 nodes.
    _wait_proxy_ready(5000, expect_in_recovery=False, timeout_s=15.0)
    _wait_proxy_ready(5001, expect_in_recovery=True, timeout_s=15.0)

    for node in nodes:
        code_h, body_h = _http_get(node, "/health")
        assert code_h == 200
        assert body_h["term"] == first_term

        code_p, _ = _http_get(node, "/primary")
        code_r, _ = _http_get(node, "/replica")
        if node == leader:
            assert code_p == 200
            assert code_r == 503
        else:
            assert code_p == 503
            assert code_r == 200

    # 2. Initialize table through HAProxy :5000.
    with _connect_proxy(5000) as conn:
        with conn.cursor() as cur:
            cur.execute("CREATE TABLE IF NOT EXISTS routing_writes(seq int PRIMARY KEY, writer_node int);")
            cur.execute("SELECT pg_is_in_recovery();")
            assert cur.fetchone() == (False,)

    # 3. Run continuous writes through :5000 across a hard kill of pg1.
    stop_event = threading.Event()
    write_events: list[tuple[float, int, int]] = []
    seq = 1

    def writer() -> None:
        nonlocal seq
        while not stop_event.is_set():
            try:
                with _connect_proxy(5000, timeout=1.5) as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            "INSERT INTO routing_writes(seq, writer_node) "
                            "SELECT %s, (SELECT node_id FROM raft.status()) "
                            "RETURNING writer_node;",
                            (seq,),
                        )
                        row = cur.fetchone()
                        if row is not None:
                            write_events.append((time.monotonic(), seq, int(row[0])))
                            seq += 1
            except Exception:
                pass
            time.sleep(0.1)

    t = threading.Thread(target=writer, daemon=True)
    t.start()
    try:
        # Let writes succeed against pg1 first.
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and len(write_events) < 5:
            time.sleep(0.1)
        assert len(write_events) >= 5, "Expected writes via :5000 before kill"
        assert all(w[2] == NODE_IDS["pg1"] for w in write_events)

        t_kill = time.monotonic()
        kill_node("pg1")

        # Wait for new leader to be elected and writes to resume on a DIFFERENT node via :5000!
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            post_kill_new = [w for w in write_events if w[0] > t_kill and w[2] != NODE_IDS["pg1"]]
            if len(post_kill_new) >= 5:
                break
            time.sleep(0.1)
    finally:
        stop_event.set()
        t.join(timeout=5.0)

    before_kill = [w for w in write_events if w[0] <= t_kill]
    after_kill_new = [w for w in write_events if w[0] > t_kill and w[2] != NODE_IDS["pg1"]]
    assert before_kill, "No writes before kill"
    assert len(after_kill_new) >= 5, f"Writes did not resume on new primary via :5000: {write_events[-10:]}"

    downtime_s = after_kill_new[0][0] - before_kill[-1][0]
    assert downtime_s < 10.0, f"Failover write downtime via HAProxy was {downtime_s:.2f}s (limit 10s)"

    # 4. Verify :5000 still lands on primary and :5001 still lands on replica.
    with _connect_proxy(5000) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT pg_is_in_recovery();")
            assert cur.fetchone() == (False,)

    _wait_proxy_ready(5001, expect_in_recovery=True, timeout_s=10.0)
