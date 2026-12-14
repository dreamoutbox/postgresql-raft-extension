#!/usr/bin/env bash
#
# Perform a graceful manual leader switchover with zero WAL loss:
#   1. Verifies the current promoted Raft leader and confirms at least one
#      healthy streaming standby exists (quorum safety check).
#   2. Runs CHECKPOINT on the leader and waits for a streaming standby to
#      replay up to the leader's current WAL LSN.
#   3. Gracefully stops the current leader (SIGTERM fast shutdown) so the
#      surviving majority elects and promotes a new leader.
#   4. Restarts the former leader (unless --no-rejoin is passed) so it
#      automatically rewinds and rejoins as a streaming standby.
#
# Note: pg_raft currently does not implement Raft TimeoutNow leadership
# transfer, so any healthy up-to-date standby may win the election.
#
# Usage:
#   ./scripts/switchover.sh
#   ./scripts/switchover.sh --no-rejoin
#
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
# shellcheck source=lib/cluster-common.sh
source "${ROOT_DIR}/scripts/lib/cluster-common.sh"

REJOIN="true"
if [ "${1:-}" = "--no-rejoin" ]; then
    REJOIN="false"
elif [ "$#" -gt 0 ]; then
    echo "Usage: $0 [--no-rejoin]" >&2
    exit 1
fi

leader_info="$(find_current_leader || true)"
if [ -z "$leader_info" ]; then
    echo "ERROR: no active promoted Raft leader found. Is the cluster running?" >&2
    exit 1
fi

OLD_LEADER="${leader_info%% *}"
OLD_META="${leader_info#* }"
echo "Current leader: ${OLD_LEADER} (${OLD_META})"

streaming_count="$(docker exec "$OLD_LEADER" psql -U postgres -d postgres -tAc \
    "SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming';" 2>/dev/null || echo 0)"
if [ "${streaming_count:-0}" -lt 1 ]; then
    echo "ERROR: refusing switchover — no healthy streaming standby connected to ${OLD_LEADER}." >&2
    exit 1
fi
echo "Healthy streaming standbys: ${streaming_count}"

echo "Flushing WAL (CHECKPOINT) on ${OLD_LEADER} and waiting for standby catch-up..."
docker exec "$OLD_LEADER" psql -U postgres -d postgres -c "CHECKPOINT;" >/dev/null
target_lsn="$(docker exec "$OLD_LEADER" psql -U postgres -d postgres -tAc "SELECT pg_current_wal_lsn();")"

synced="false"
for _ in $(seq 1 20); do
    caught_up="$(docker exec "$OLD_LEADER" psql -U postgres -d postgres -tAc \
        "SELECT count(*) FROM pg_stat_replication WHERE state = 'streaming' AND replay_lsn IS NOT NULL AND pg_wal_lsn_diff(replay_lsn, '${target_lsn}') >= 0;" \
        2>/dev/null || echo 0)"
    if [ "${caught_up:-0}" -ge 1 ]; then
        synced="true"
        break
    fi
    sleep 0.5
done

if [ "$synced" != "true" ]; then
    echo "ERROR: timed out waiting for standby replay_lsn to reach ${target_lsn}." >&2
    exit 1
fi
echo "Standby synced to LSN ${target_lsn}."

echo "Gracefully stopping ${OLD_LEADER}..."
docker stop "$OLD_LEADER" >/dev/null

echo "Waiting for surviving nodes to elect and promote a new leader..."
NEW_LEADER=""
NEW_META=""
for _ in $(seq 1 40); do
    next_info="$(find_current_leader || true)"
    if [ -n "$next_info" ]; then
        cand="${next_info%% *}"
        if [ "$cand" != "$OLD_LEADER" ]; then
            NEW_LEADER="$cand"
            NEW_META="${next_info#* }"
            echo "New leader promoted: ${NEW_LEADER} (${NEW_META})"
            break
        fi
    fi
    sleep 0.5
done

if [ -z "$NEW_LEADER" ]; then
    echo "ERROR: timed out waiting for a new leader!" >&2
    exit 1
fi

if [ "$REJOIN" = "true" ]; then
    echo "Restarting ${OLD_LEADER} to rejoin as a streaming standby..."
    docker start "$OLD_LEADER" >/dev/null
    for _ in $(seq 1 60); do
        rcv="$(docker exec "$OLD_LEADER" psql -U postgres -d postgres -tAc \
            "SELECT status || ' from ' || sender_host FROM pg_stat_wal_receiver;" 2>/dev/null || true)"
        if [[ "$rcv" == streaming* ]]; then
            echo "${OLD_LEADER} rejoined cleanly: ${rcv}"
            echo "Switchover complete: ${OLD_LEADER} -> ${NEW_LEADER}"
            exit 0
        fi
        sleep 0.5
    done
    echo "ERROR: timed out waiting for ${OLD_LEADER} to start streaming!" >&2
    exit 1
fi

echo "Switchover complete: ${OLD_LEADER} -> ${NEW_LEADER} (old leader left stopped)"
