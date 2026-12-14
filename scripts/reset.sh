#!/usr/bin/env bash
#
# Tear down the entire Docker Compose cluster and wipe all PostgreSQL data
# volumes, host-mounted Raft state files, and generated pg_raft.conf files.
#
# Usage:
#   ./scripts/reset.sh
#
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

docker compose down -v --remove-orphans

for node in node1 node2 node3; do
    find "cluster/${node}/raft" -mindepth 1 ! -name '.gitkeep' -delete 2>/dev/null || true
    rm -f "cluster/${node}/conf/pg_raft.conf" "cluster/${node}/conf/pg_raft.conf.tmp"
done
