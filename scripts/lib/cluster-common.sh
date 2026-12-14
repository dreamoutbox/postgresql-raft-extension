#!/usr/bin/env bash
#
# Shared helper functions for cluster management scripts (leader discovery and
# node status path lookup). Intended to be sourced by scripts in scripts/.
#
# Usage:
#   source "${ROOT_DIR}/scripts/lib/cluster-common.sh"
#   leader_info="$(find_current_leader)"
#

node_status_json() {
    case "$1" in
        pg1) echo "${ROOT_DIR}/cluster/node1/raft/status.json" ;;
        pg2) echo "${ROOT_DIR}/cluster/node2/raft/status.json" ;;
        pg3) echo "${ROOT_DIR}/cluster/node3/raft/status.json" ;;
        *)   echo "" ;;
    esac
}

# Return 0 if the given container is a writable, promoted PostgreSQL primary.
# Connects over TCP (127.0.0.1) so the temporary Unix-socket-only initdb server
# inside docker-entrypoint.sh is never mistaken for the live PostgreSQL server.
is_writable_primary() {
    local node="$1"
    local writable
    writable="$(docker exec -e PGPASSWORD=postgres "$node" \
        psql -h 127.0.0.1 -p 5432 -U postgres -d postgres -tAc \
        "SELECT (NOT pg_is_in_recovery()) AND current_setting('default_transaction_read_only') = 'off';" \
        2>/dev/null || true)"
    [ "$writable" = "t" ]
}

# Find the active promoted Raft leader among pg1, pg2, pg3.
# Prints "<node> leader|<term>|f" to stdout and returns 0, or returns 1 if none.
find_current_leader() {
    local node row status_file role term
    for node in pg1 pg2 pg3; do
        if ! is_writable_primary "$node"; then
            continue
        fi

        row="$(docker exec "$node" psql -U postgres -d postgres -tAc \
            "SELECT role, term, pg_is_in_recovery() FROM raft.status();" 2>/dev/null || true)"
        if [[ "$row" == leader\|*\|f ]]; then
            printf '%s %s\n' "$node" "$row"
            return 0
        fi

        # Fallback when CREATE EXTENSION pg_raft has not been run in SQL yet.
        status_file="$(node_status_json "$node")"
        if [ -r "$status_file" ]; then
            role="$(awk -F'"' '/"role"/ {print $4}' "$status_file" || true)"
            term="$(awk -F'[:, ]+' '/"term"/ {print $3}' "$status_file" || true)"
            if [ "$role" = "leader" ]; then
                printf '%s leader|%s|f\n' "$node" "${term:-?}"
                return 0
            fi
        fi
    done
    return 1
}
