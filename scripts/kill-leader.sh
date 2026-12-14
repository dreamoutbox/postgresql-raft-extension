#!/usr/bin/env bash
#
# Demo script: find the current promoted Raft leader, hard-kill it (SIGKILL),
# wait for a surviving node to be elected and promoted, and optionally restart
# the old leader (--rejoin) to trigger automatic pg_rewind rejoin.
#
# Usage:
#   ./scripts/kill-leader.sh
#   ./scripts/kill-leader.sh --rejoin
#
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=lib/cluster-common.sh
source "${ROOT_DIR}/scripts/lib/cluster-common.sh"

REJOIN="false"
if [ "${1:-}" = "--rejoin" ]; then
    REJOIN="true"
fi

leader_info="$(find_current_leader || true)"
if [ -z "$leader_info" ]; then
    echo "No active promoted Raft leader found. Is the cluster running?" >&2
    exit 1
fi

OLD_LEADER="${leader_info%% *}"
OLD_META="${leader_info#* }"
echo "Current leader: ${OLD_LEADER} (${OLD_META})"
echo "Killing ${OLD_LEADER} with SIGKILL..."
docker kill "$OLD_LEADER" >/dev/null

echo "Waiting for surviving nodes to elect and promote a new leader..."
NEW_LEADER=""
for _ in $(seq 1 40); do
    next_info="$(find_current_leader || true)"
    if [ -n "$next_info" ]; then
        cand="${next_info%% *}"
        if [ "$cand" != "$OLD_LEADER" ]; then
            NEW_LEADER="$cand"
            echo "New leader promoted: ${NEW_LEADER} (${next_info#* })"
            break
        fi
    fi
    sleep 0.5
done

if [ -z "$NEW_LEADER" ]; then
    echo "Timed out waiting for a new leader!" >&2
    exit 1
fi

if [ "$REJOIN" = "true" ]; then
    echo "Restarting ${OLD_LEADER} to trigger automatic pg_rewind rejoin..."
    docker start "$OLD_LEADER" >/dev/null
    for _ in $(seq 1 40); do
        rcv="$(docker exec "$OLD_LEADER" psql -U postgres -d postgres -tAc \
            "SELECT status || ' from ' || sender_host FROM pg_stat_wal_receiver;" 2>/dev/null || true)"
        if [[ "$rcv" == streaming* ]]; then
            echo "${OLD_LEADER} rejoined cleanly: ${rcv}"
            exit 0
        fi
        sleep 0.5
    done
    echo "Timed out waiting for ${OLD_LEADER} to start streaming!" >&2
    exit 1
fi
