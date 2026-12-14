"""Phase 6 integration tests: leader lease and split-brain fencing."""

from __future__ import annotations

import threading
import time

from cluster import (
    NODE_IDS,
    connect,
    execute,
    is_in_recovery,
    read_status_json,
    run_cmd,
    wait_for_single_leader,
)


def _try_write(node: str, seq: int) -> bool:
    """Attempt a real write on `node`; return True iff the write committed."""
    try:
        with connect(node, timeout=1.0) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "INSERT INTO fence_probe(node, seq) VALUES (%s, %s);",
                    (node, seq),
                )
        return True
    except Exception:
        return False


def test_partition_leader_fences_shutdown_no_split_brain(fresh_cluster: list[str]) -> None:
    nodes = fresh_cluster
    leader, statuses = wait_for_single_leader(nodes, timeout_s=15.0)
    assert leader == "pg1"
    first_term = statuses[leader].term

    execute(
        "pg1",
        "CREATE TABLE IF NOT EXISTS fence_probe("
        "id serial PRIMARY KEY, node text, seq int, created_at timestamptz DEFAULT now());",
    )
    assert _try_write("pg1", 0), "Initial primary pg1 must be writable"

    stop_event = threading.Event()
    samples: list[tuple[float, list[str]]] = []
    seq_counter = 1

    def sampler() -> None:
        nonlocal seq_counter
        while not stop_event.is_set():
            writable: list[str] = []
            ts = time.monotonic()
            for n in nodes:
                if _try_write(n, seq_counter):
                    writable.append(n)
                seq_counter += 1
            samples.append((ts, writable))
            time.sleep(0.1)

    thread = threading.Thread(target=sampler, daemon=True)
    thread.start()

    try:
        time.sleep(0.3)
        t_isolate = time.monotonic()
        run_cmd(["./scripts/partition.sh", "isolate", "pg1"])

        # Majority side (pg2, pg3) must elect and promote a new primary.
        survivors = ["pg2", "pg3"]
        new_leader, _ = wait_for_single_leader(
            survivors,
            timeout_s=10.0,
            min_term=first_term + 1,
            exclude_node_id=NODE_IDS["pg1"],
        )

        # Wait for new_leader to become writable.
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if not is_in_recovery(new_leader) and _try_write(new_leader, 999999):
                break
            time.sleep(0.15)
        assert not is_in_recovery(new_leader)
        assert _try_write(new_leader, 1000000), f"New leader {new_leader} must accept writes"

        # Wait briefly so sampler observes steady state with new primary only.
        time.sleep(1.0)
    finally:
        stop_event.set()
        thread.join(timeout=5.0)
        run_cmd(["./scripts/partition.sh", "heal", "pg1"], check=False)

    # 1. Verify NO sample ever saw two writable nodes simultaneously!
    split_brain_samples = [(ts - t_isolate, w) for ts, w in samples if len(w) > 1]
    assert not split_brain_samples, f"Split-brain detected! Samples with >1 writer: {split_brain_samples}"

    # 2. Verify pg1 stopped accepting writes within lease window (< 2.0s after isolate).
    pg1_writes_after = [ts - t_isolate for ts, w in samples if "pg1" in w and ts >= t_isolate]
    if pg1_writes_after:
        assert max(pg1_writes_after) < 2.0, (
            f"pg1 stayed writable too long after isolation: {max(pg1_writes_after):.2f}s"
        )

    # 3. Verify new_leader became writable.
    new_leader_writes = [ts for ts, w in samples if new_leader in w]
    assert new_leader_writes, f"Sampler never observed {new_leader} accepting writes"

    # 4. Verify pg1 recorded fence:shutdown in status.json (or pg_raft.conf has read-only guard).
    pg1_disk = read_status_json("pg1")
    assert "fence" in pg1_disk["last_action"] or pg1_disk["role"] != "leader"


def test_partition_leader_fences_read_only_mode(fresh_cluster: list[str]) -> None:
    nodes = fresh_cluster
    leader, statuses = wait_for_single_leader(nodes, timeout_s=15.0)
    assert leader == "pg1"
    first_term = statuses[leader].term

    execute(
        "pg1",
        "CREATE TABLE IF NOT EXISTS fence_probe("
        "id serial PRIMARY KEY, node text, seq int, created_at timestamptz DEFAULT now());",
    )
    execute("pg1", "ALTER SYSTEM SET pg_raft.fence_mode = 'read_only';")
    execute("pg1", "SELECT pg_reload_conf();")
    time.sleep(0.3)

    run_cmd(["./scripts/partition.sh", "isolate", "pg1"])
    try:
        # pg1 must become non-writable (read_only) within lease timeout while staying up.
        deadline = time.monotonic() + 5.0
        fenced_ro = False
        while time.monotonic() < deadline:
            if not _try_write("pg1", 42):
                fenced_ro = True
                break
            time.sleep(0.15)
        assert fenced_ro, "pg1 remained writable in read_only fence mode"

        # Majority side elects and promotes a new writable primary.
        survivors = ["pg2", "pg3"]
        new_leader, _ = wait_for_single_leader(
            survivors,
            timeout_s=10.0,
            min_term=first_term + 1,
            exclude_node_id=NODE_IDS["pg1"],
        )

        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if not is_in_recovery(new_leader) and _try_write(new_leader, 43):
                break
            time.sleep(0.15)
        assert not is_in_recovery(new_leader)
        assert _try_write(new_leader, 44)
        assert not _try_write("pg1", 45), "Fenced pg1 must still reject writes"

        pg1_disk = read_status_json("pg1")
        assert pg1_disk["last_action"] == "fence:read_only"
    finally:
        run_cmd(["./scripts/partition.sh", "heal", "pg1"], check=False)
