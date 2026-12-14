"""Shared pytest fixtures for pg_raft integration tests."""

from __future__ import annotations

from collections.abc import Iterator

import pytest

from cluster import (
    NODE_PORTS,
    compose_up,
    ensure_extension,
    reset_cluster,
    wait_for_sql_ready,
)


@pytest.fixture()
def fresh_cluster() -> Iterator[list[str]]:
    """Start a clean 3-node cluster with pg_raft installed, and reset on teardown."""
    nodes = list(NODE_PORTS.keys())
    reset_cluster()
    compose_up(build=True)
    wait_for_sql_ready(nodes, timeout_s=45.0)
    ensure_extension(primary="pg1", nodes=nodes, timeout_s=20.0)
    try:
        yield nodes
    finally:
        reset_cluster()
