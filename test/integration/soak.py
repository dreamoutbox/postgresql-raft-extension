"""Randomized soak test for pg_raft: repeated leader kills, partitions, and rejoins.

Verifies two continuous invariants under quorum synchronous replication:
  1. Single-writer safety: at most one node accepts writes at any sampled instant.
  2. Zero acknowledged-commit loss: every committed sequence number via HAProxy
     :5000 survives every failover and converges across all 3 nodes.
"""

from __future__ import annotations

import argparse
import random
import sys
import threading
import time

import psycopg

from cluster import (
    NODE_IDS,
    NODE_PORTS,
    compose_up,
    connect,
    ensure_extension,
    execute,
    is_in_recovery,
    kill_node,
    query_one,
    reset_cluster,
    run_cmd,
    start_node,
    wait_for_single_leader,
    wait_for_sql_ready,
)


def _connect_proxy(timeout: float = 2.0) -> psycopg.Connection[object]:
    return psycopg.connect(
        host="127.0.0.1",
        port=5000,
        user="postgres",
        password="postgres",
        dbname="postgres",
        connect_timeout=int(max(1, timeout)),
        autocommit=True,
    )


def _is_writable_node(node: str) -> bool:
    try:
        with connect(node, timeout=1.0) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT (NOT pg_is_in_recovery()) "
                    "AND current_setting('default_transaction_read_only') = 'off';"
                )
                row = cur.fetchone()
                return bool(row and row[0])
    except Exception:
        return False


def _wait_all_healthy(nodes: list[str], timeout_s: float = 45.0) -> tuple[str, int]:
    wait_for_sql_ready(nodes, timeout_s=timeout_s)
    leader, statuses = wait_for_single_leader(nodes, timeout_s=timeout_s)
    standbys = [n for n in nodes if n != leader]

    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            if is_in_recovery(leader):
                time.sleep(0.2)
                continue
            streaming_ok = True
            for sb in standbys:
                row = query_one(sb, "SELECT status, sender_host FROM pg_stat_wal_receiver;")
                if row is None or row[0] != "streaming" or row[1] != leader:
                    streaming_ok = False
                    break
            if streaming_ok:
                return leader, statuses[leader].term
        except Exception:
            pass
        time.sleep(0.25)

    raise TimeoutError(f"Cluster did not reach 1 primary + 2 streaming standbys within {timeout_s}s")


def run_soak(duration_s: float, seed: int) -> int:
    rng = random.Random(seed)
    nodes = list(NODE_PORTS.keys())

    print(f"Starting pg_raft soak test: duration={duration_s:.0f}s seed={seed}", flush=True)
    reset_cluster()
    compose_up(build=True)

    stop_event = threading.Event()
    acked_seqs: set[int] = set()
    acked_lock = threading.Lock()
    split_brain_events: list[tuple[float, list[str]]] = []
    writer_nodes_seen: list[int] = []
    seq = 1
    start_ts = time.monotonic()

    try:
        wait_for_sql_ready(nodes, timeout_s=45.0)
        ensure_extension(primary="pg1", nodes=nodes, timeout_s=20.0)
        leader, term = _wait_all_healthy(nodes, timeout_s=30.0)

        # Enable quorum sync mode on all 3 nodes.
        for node in nodes:
            execute(node, "ALTER SYSTEM SET pg_raft.sync_mode = 'quorum';")
            execute(node, "SELECT pg_reload_conf();")

        # Wait for HAProxy :5000 to be ready and create soak table.
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            try:
                with _connect_proxy() as conn:
                    with conn.cursor() as cur:
                        cur.execute(
                            "CREATE TABLE IF NOT EXISTS soak_commits("
                            "seq int PRIMARY KEY, writer_node int);"
                        )
                        break
            except Exception:
                time.sleep(0.2)

        def writer_thread() -> None:
            nonlocal seq
            while not stop_event.is_set():
                try:
                    with _connect_proxy(timeout=1.5) as conn:
                        with conn.cursor() as cur:
                            while not stop_event.is_set():
                                cur.execute(
                                    "INSERT INTO soak_commits(seq, writer_node) "
                                    "SELECT %s, (SELECT node_id FROM raft.status()) "
                                    "RETURNING writer_node;",
                                    (seq,),
                                )
                                row = cur.fetchone()
                                if row is not None:
                                    with acked_lock:
                                        acked_seqs.add(seq)
                                        writer_nodes_seen.append(int(row[0]))
                                    seq += 1
                                time.sleep(0.05)
                except Exception:
                    time.sleep(0.1)

        def split_brain_monitor() -> None:
            while not stop_event.is_set():
                writable = [n for n in nodes if _is_writable_node(n)]
                if len(writable) > 1:
                    split_brain_events.append((time.monotonic() - start_ts, writable))
                time.sleep(0.2)

        wt = threading.Thread(target=writer_thread, daemon=True)
        mt = threading.Thread(target=split_brain_monitor, daemon=True)
        wt.start()
        mt.start()

        cycle = 0
        end_ts = start_ts + duration_s

        while time.monotonic() < end_ts:
            cycle += 1
            leader, term = _wait_all_healthy(nodes, timeout_s=45.0)
            # Let a few commits succeed before injecting the next fault.
            with acked_lock:
                before_count = len(acked_seqs)
            wait_writes_deadline = time.monotonic() + 10.0
            while time.monotonic() < wait_writes_deadline:
                with acked_lock:
                    if len(acked_seqs) >= before_count + 5:
                        break
                time.sleep(0.1)

            fault = rng.choice(["kill", "partition"])
            survivors = [n for n in nodes if n != leader]

            if fault == "kill":
                kill_node(leader)
            else:
                run_cmd(["./scripts/partition.sh", "isolate", leader])

            try:
                new_leader, _ = wait_for_single_leader(
                    survivors,
                    timeout_s=15.0,
                    min_term=term + 1,
                    exclude_node_id=NODE_IDS[leader],
                )
                # Wait for writes to succeed on the newly promoted leader via :5000.
                new_id = NODE_IDS[new_leader]
                resume_deadline = time.monotonic() + 20.0
                while time.monotonic() < resume_deadline:
                    with acked_lock:
                        if writer_nodes_seen and writer_nodes_seen[-1] == new_id:
                            break
                    time.sleep(0.15)
            finally:
                if fault == "kill":
                    start_node(leader)
                else:
                    run_cmd(["./scripts/partition.sh", "heal", leader], check=False)

            # Wait for old leader to rewind & rejoin, then verify invariants.
            active_leader, _ = _wait_all_healthy(nodes, timeout_s=45.0)

            with _connect_proxy() as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT seq FROM soak_commits;")
                    present = {int(r[0]) for r in cur.fetchall()}

            with acked_lock:
                acked_snapshot = set(acked_seqs)

            missing = sorted(acked_snapshot - present)
            elapsed = time.monotonic() - start_ts
            print(
                f"[t={elapsed:6.1f}s] cycle={cycle} fault={fault:9s} "
                f"target={leader} -> leader={active_leader} "
                f"acked={len(acked_snapshot)} present={len(present)} "
                f"lost={len(missing)} split_brain={len(split_brain_events)}",
                flush=True,
            )

            if split_brain_events:
                print(f"FAIL: split-brain detected: {split_brain_events}", file=sys.stderr)
                return 1
            if missing:
                print(f"FAIL: lost acknowledged commits: {missing[:20]}", file=sys.stderr)
                return 1

        stop_event.set()
        wt.join(timeout=5.0)
        mt.join(timeout=5.0)

        # Final convergence check across all 3 nodes.
        with _connect_proxy() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT seq FROM soak_commits;")
                final_present = {int(r[0]) for r in cur.fetchall()}

        missing = sorted(acked_seqs - final_present)
        if missing:
            print(f"FAIL: final missing commits: {missing[:20]}", file=sys.stderr)
            return 1
        if split_brain_events:
            print(f"FAIL: split-brain events recorded: {split_brain_events}", file=sys.stderr)
            return 1

        for node in nodes:
            deadline = time.monotonic() + 15.0
            cnt = 0
            while time.monotonic() < deadline:
                row = query_one(node, "SELECT count(*) FROM soak_commits;")
                if row is not None:
                    cnt = int(row[0])
                    if cnt == len(final_present):
                        break
                time.sleep(0.2)
            if cnt != len(final_present):
                print(
                    f"FAIL: node {node} row count {cnt} != expected {len(final_present)}",
                    file=sys.stderr,
                )
                return 1

        print(
            f"PASS: soak completed cleanly ({cycle} fault cycles, "
            f"{len(acked_seqs)} acked commits, 0 lost, 0 split-brain)",
            flush=True,
        )
        return 0
    finally:
        stop_event.set()
        for n in nodes:
            run_cmd(["./scripts/partition.sh", "heal", n], check=False)
        reset_cluster()


def main() -> int:
    parser = argparse.ArgumentParser(description="Run pg_raft randomized failover soak test.")
    parser.add_argument("--minutes", type=float, default=30.0, help="Soak duration in minutes.")
    parser.add_argument("--seconds", type=float, default=None, help="Override duration in seconds.")
    parser.add_argument("--seed", type=int, default=42, help="PRNG seed.")
    args = parser.parse_args()

    duration_s = args.seconds if args.seconds is not None else args.minutes * 60.0
    return run_soak(duration_s=duration_s, seed=args.seed)


if __name__ == "__main__":
    raise SystemExit(main())
