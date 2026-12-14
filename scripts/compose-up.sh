#!/usr/bin/env bash
#
# Start the 3-node pg_raft cluster and HAProxy in detached mode using the
# ghcr.io/dreamoutbox/pg_raft image, wait for the PostgreSQL primary to become
# ready, and install the pg_raft SQL extension (CREATE EXTENSION IF NOT EXISTS
# pg_raft). Run ./scripts/build-image.sh first when building locally.
#
# Usage:
#   ./scripts/compose-up.sh
#   ./scripts/compose-up.sh pg1 pg2 pg3
#
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

# shellcheck source=lib/cluster-common.sh
source "${ROOT_DIR}/scripts/lib/cluster-common.sh"

docker compose up -d "$@"

# Determine which PostgreSQL services were requested.
pg_nodes=()
if [ "$#" -eq 0 ]; then
    pg_nodes=(pg1 pg2 pg3)
else
    for arg in "$@"; do
        case "$arg" in
            pg1|pg2|pg3) pg_nodes+=("$arg") ;;
        esac
    done
fi

if [ "${#pg_nodes[@]}" -eq 0 ]; then
    exit 0
fi

echo "Waiting for PostgreSQL primary to accept writes..."
primary=""
for _ in $(seq 1 120); do
    for node in "${pg_nodes[@]}"; do
        if is_writable_primary "$node"; then
            primary="$node"
            break 2
        fi
    done
    sleep 0.5
done

if [ -z "$primary" ]; then
    echo "ERROR: timed out waiting for a writable PostgreSQL primary among: ${pg_nodes[*]}" >&2
    exit 1
fi

echo "Installing pg_raft extension on ${primary}..."
docker exec -e PGPASSWORD=postgres "$primary" \
    psql -h 127.0.0.1 -p 5432 -U postgres -d postgres -v ON_ERROR_STOP=1 -c \
    "CREATE EXTENSION IF NOT EXISTS pg_raft;" >/dev/null

echo "Waiting for all nodes (${pg_nodes[*]}) to be SQL-ready with pg_raft..."
for _ in $(seq 1 60); do
    ready=0
    for node in "${pg_nodes[@]}"; do
        if docker exec -e PGPASSWORD=postgres "$node" \
            psql -h 127.0.0.1 -p 5432 -U postgres -d postgres -tAc \
            "SELECT raft.version();" >/dev/null 2>&1; then
            ready=$((ready + 1))
        fi
    done
    if [ "$ready" -eq "${#pg_nodes[@]}" ]; then
        echo "Cluster ready (primary=${primary}, pg_raft extension installed on ${ready}/${#pg_nodes[@]} nodes)."
        exit 0
    fi
    sleep 0.5
done

echo "ERROR: timed out waiting for pg_raft extension to replicate to all nodes (${pg_nodes[*]})." >&2
exit 1
