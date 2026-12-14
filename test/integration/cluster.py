"""Docker Compose cluster harness for pg_raft integration tests."""

from __future__ import annotations

import json
import subprocess
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg

ROOT_DIR = Path(__file__).resolve().parents[2]

NODE_PORTS: dict[str, int] = {
    "pg1": 15431,
    "pg2": 15432,
    "pg3": 15433,
}

NODE_IDS: dict[str, int] = {
    "pg1": 1,
    "pg2": 2,
    "pg3": 3,
}

ID_TO_NODE: dict[int, str] = {v: k for k, v in NODE_IDS.items()}


@dataclass(frozen=True)
class RaftStatus:
    node_id: int
    role: str
    term: int
    voted_for: int
    leader_id: int
    commit_index: int
    last_log_index: int
    last_log_term: int


def run_cmd(args: list[str], check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        args,
        cwd=ROOT_DIR,
        text=True,
        capture_output=True,
        check=check,
    )


def reset_cluster() -> None:
    run_cmd(["./scripts/reset.sh"])


def compose_up(build: bool = True) -> None:
    if build:
        run_cmd(["./scripts/compose-up.sh"])
    else:
        run_cmd(["docker", "compose", "up", "-d"])


def stop_node(node: str) -> None:
    run_cmd(["docker", "stop", node])


def kill_node(node: str) -> None:
    run_cmd(["docker", "kill", node])


def start_node(node: str) -> None:
    run_cmd(["docker", "start", node])


def restart_node(node: str) -> None:
    run_cmd(["docker", "restart", node])


def connect(node: str, timeout: float = 2.0) -> psycopg.Connection[Any]:
    return psycopg.connect(
        host="127.0.0.1",
        port=NODE_PORTS[node],
        user="postgres",
        password="postgres",
        dbname="postgres",
        connect_timeout=int(max(1, timeout)),
        autocommit=True,
    )


def query_one(node: str, sql: str, timeout: float = 2.0) -> tuple[Any, ...] | None:
    with connect(node, timeout=timeout) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)
            return cur.fetchone()


def execute(node: str, sql: str, timeout: float = 2.0) -> None:
    with connect(node, timeout=timeout) as conn:
        with conn.cursor() as cur:
            cur.execute(sql)


def is_in_recovery(node: str) -> bool:
    row = query_one(node, "SELECT pg_is_in_recovery();")
    assert row is not None
    return bool(row[0])


def get_raft_status(node: str) -> RaftStatus:
    row = query_one(
        node,
        "SELECT node_id, role, term, voted_for, leader_id, commit_index, "
        "last_log_index, last_log_term FROM raft.status();",
    )
    assert row is not None
    return RaftStatus(
        node_id=int(row[0]),
        role=str(row[1]),
        term=int(row[2]),
        voted_for=int(row[3]),
        leader_id=int(row[4]),
        commit_index=int(row[5]),
        last_log_index=int(row[6]),
        last_log_term=int(row[7]),
    )


def read_status_json(node: str) -> dict[str, Any]:
    node_num = NODE_IDS[node]
    path = ROOT_DIR / "cluster" / f"node{node_num}" / "raft" / "status.json"
    return json.loads(path.read_text(encoding="utf-8"))


def wait_for_sql_ready(nodes: list[str], timeout_s: float = 30.0) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        ready = 0
        for node in nodes:
            try:
                if query_one(node, "SELECT 1;") == (1,):
                    ready += 1
            except Exception:
                pass
        if ready == len(nodes):
            return
        time.sleep(0.3)
    raise TimeoutError(f"Nodes {nodes} did not become SQL-ready within {timeout_s}s")


def ensure_extension(primary: str = "pg1", nodes: list[str] | None = None, timeout_s: float = 20.0) -> None:
    execute(primary, "CREATE EXTENSION IF NOT EXISTS pg_raft;")
    targets = nodes or list(NODE_PORTS.keys())
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        ok = 0
        for node in targets:
            try:
                row = query_one(node, "SELECT raft.version();")
                if row is not None:
                    ok += 1
            except Exception:
                pass
        if ok == len(targets):
            return
        time.sleep(0.25)
    raise TimeoutError(f"pg_raft extension did not replicate to {targets}")


def wait_for_single_leader(
    nodes: list[str],
    timeout_s: float = 15.0,
    min_term: int = 1,
    exclude_node_id: int | None = None,
) -> tuple[str, dict[str, RaftStatus]]:
    """Wait until all given nodes agree on a single Raft leader."""
    deadline = time.monotonic() + timeout_s
    last_statuses: dict[str, RaftStatus] = {}
    while time.monotonic() < deadline:
        statuses: dict[str, RaftStatus] = {}
        try:
            for node in nodes:
                statuses[node] = get_raft_status(node)
        except Exception:
            time.sleep(0.2)
            continue

        last_statuses = statuses
        leaders = [s for s in statuses.values() if s.role == "leader"]
        if len(leaders) == 1:
            leader = leaders[0]
            all_agree = all(
                s.leader_id == leader.node_id and s.term == leader.term
                for s in statuses.values()
            )
            if (
                all_agree
                and leader.term >= min_term
                and leader.node_id != exclude_node_id
            ):
                return ID_TO_NODE[leader.node_id], statuses
        time.sleep(0.2)
    raise TimeoutError(
        f"Cluster {nodes} did not converge on a single leader within {timeout_s}s "
        f"(last statuses: {last_statuses})"
    )
