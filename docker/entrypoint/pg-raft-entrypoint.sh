#!/usr/bin/env bash
#
# Main container entrypoint for pg_raft nodes:
#   1. Ensures bind-mounted config and raft state directories are writable.
#   2. On empty PGDATA for non-bootstrap nodes, runs bootstrap-standby.sh.
#   3. On existing PGDATA without standby.signal (a former primary restarting
#      after crash, kill, or fencing), waits for a reachable Raft leader via
#      find-leader.sh and runs rejoin.sh (pg_rewind + standby.signal). Never
#      self-promotes outside Raft.
#   4. Hands off to the official postgres docker-entrypoint.sh.
#
# Usage (Docker ENTRYPOINT):
#   /usr/local/bin/pg-raft-entrypoint.sh postgres -c config_file=/etc/postgresql/postgresql.conf
#
set -euo pipefail

prepare_bind_dirs() {
    if [ "$(id -u)" = "0" ]; then
        mkdir -p /var/lib/pg_raft /etc/postgresql
        chmod 0777 /var/lib/pg_raft /etc/postgresql
    fi
}

enter_read_only_election_mode() {
    local pg_raft_conf="/etc/postgresql/pg_raft.conf"
    {
        echo "# Managed by pg_raft (booting read-only to participate in Raft election)"
        echo "default_transaction_read_only = on"
    } > "${pg_raft_conf}.tmp"
    chmod 0644 "${pg_raft_conf}.tmp"
    mv "${pg_raft_conf}.tmp" "$pg_raft_conf"
}

wait_for_leader_and_rejoin() {
    local attempts=0
    local reachable_no_leader=0
    local leader_host=""

    while true; do
        leader_host="$(/usr/local/bin/find-leader.sh 2>/dev/null || true)"
        if [ -n "$leader_host" ]; then
            echo "pg-raft-entrypoint: discovered current Raft leader '${leader_host}'; running rejoin..."
            /usr/local/bin/rejoin.sh "$leader_host"
            return 0
        fi

        # If peers are reachable on the cluster network but no active primary exists
        # (e.g. double-kill or full cluster restart), boot PostgreSQL read-only so
        # the pg_raft worker can form quorum and elect a leader safely.
        # If 0 peers are reachable (network partition), stay waiting and never boot.
        if /usr/local/bin/find-leader.sh --peers-reachable 2>/dev/null; then
            reachable_no_leader=$((reachable_no_leader + 1))
            if [ "$reachable_no_leader" -ge 5 ]; then
                echo "pg-raft-entrypoint: peers reachable but no active primary after ${reachable_no_leader}s; starting read-only to join Raft election..."
                enter_read_only_election_mode
                return 0
            fi
        else
            reachable_no_leader=0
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
