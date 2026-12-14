#!/usr/bin/env bash
set -euo pipefail

# Main container entrypoint for pg_raft nodes:
#   1. Ensures bind-mounted config and raft state directories are writable.
#   2. On empty PGDATA for non-bootstrap nodes, runs bootstrap-standby.sh.
#   3. On existing PGDATA without standby.signal (a former primary restarting
#      after crash, kill, or fencing), waits for a reachable Raft leader via
#      find-leader.sh and runs rejoin.sh (pg_rewind + standby.signal). Never
#      self-promotes outside Raft.
#   4. Hands off to the official postgres docker-entrypoint.sh.

prepare_bind_dirs() {
    if [ "$(id -u)" = "0" ]; then
        mkdir -p /var/lib/pg_raft /etc/postgresql
        chmod 0777 /var/lib/pg_raft /etc/postgresql
    fi
}

wait_for_leader_and_rejoin() {
    local attempts=0
    local leader_host=""

    while true; do
        leader_host="$(/usr/local/bin/find-leader.sh 2>/dev/null || true)"
        if [ -n "$leader_host" ]; then
            echo "pg-raft-entrypoint: discovered current Raft leader '${leader_host}'; running rejoin..."
            /usr/local/bin/rejoin.sh "$leader_host"
            return 0
        fi

        attempts=$((attempts + 1))
        if [ $((attempts % 5)) -eq 1 ]; then
            echo "pg-raft-entrypoint: no Raft leader reachable yet (attempt ${attempts}); waiting (refusing to self-promote)..."
        fi
        sleep 1
    done
}

main() {
    prepare_bind_dirs

    local is_bootstrap="${PG_RAFT_IS_BOOTSTRAP:-true}"
    local primary="${PG_RAFT_BOOTSTRAP_PRIMARY:-}"

    if [ ! -s "$PGDATA/PG_VERSION" ]; then
        if [ "$is_bootstrap" != "true" ] && [ -n "$primary" ]; then
            /usr/local/bin/bootstrap-standby.sh --bootstrap-only
        fi
    elif [ ! -f "$PGDATA/standby.signal" ]; then
        # Existing primary PGDATA restarting: never start unprotected as primary.
        wait_for_leader_and_rejoin
    fi

    exec /usr/local/bin/docker-entrypoint.sh "$@"
}

main "$@"
