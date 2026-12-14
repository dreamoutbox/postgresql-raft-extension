#!/usr/bin/env bash
#
# Query configured pg_raft peers to find the current promoted Raft leader.
# Prints the leader's hostname to stdout and exits 0 if found, or exits 1 if
# no promoted leader is currently reachable.
#
# Usage (inside container):
#   leader_host="$(/usr/local/bin/find-leader.sh)"
#   /usr/local/bin/find-leader.sh --peers-reachable
#   PG_RAFT_NODE_NAME=pg1 /usr/local/bin/find-leader.sh
#
set -euo pipefail

CONF_FILE="${PG_RAFT_CONF_FILE:-/etc/postgresql/postgresql.conf}"
ENV_CONF_FILE="/etc/pg_raft/pg_raft_env.conf"
SELF_NAME="${PG_RAFT_NODE_NAME:-$(hostname)}"
REPL_USER="${PG_RAFT_REPL_USER:-postgres}"
REPL_PASSWORD="${PG_RAFT_REPL_PASSWORD:-postgres}"

parse_peers_spec() {
    if [ -n "${PG_RAFT_PEERS:-}" ]; then
        printf '%s\n' "$PG_RAFT_PEERS"
        return
    fi
    local file spec
    for file in "$ENV_CONF_FILE" "$CONF_FILE"; do
        if [ -r "$file" ]; then
            spec="$(awk -F"'" '/^[[:space:]]*pg_raft\.peers[[:space:]]*=/ { print $2; exit }' "$file")"
            if [ -n "$spec" ]; then
                printf '%s\n' "$spec"
                return
            fi
        fi
    done
}

host_for_id() {
    local target_id="$1"
    local spec="$2"
    local entry id rest host
    IFS=',' read -r -a entries <<< "$spec"
    for entry in "${entries[@]}"; do
        entry="${entry//[[:space:]]/}"
        id="${entry%%@*}"
        rest="${entry#*@}"
        host="${rest%%:*}"
        if [ "$id" = "$target_id" ]; then
            printf '%s\n' "$host"
            return 0
        fi
    done
    return 1
}

is_promoted_primary() {
    local host="$1"
    local res
    res="$(PGPASSWORD="$REPL_PASSWORD" PGCONNECT_TIMEOUT=2 \
        psql -h "$host" -p 5432 -U "$REPL_USER" -d postgres -tAc \
        "SELECT (NOT pg_is_in_recovery()) AND current_setting('default_transaction_read_only') = 'off';" 2>/dev/null || true)"
    [ "$res" = "t" ]
}

# Return 0 if at least one remote peer resolves on the cluster network (distinguishes
# multi-node recovery from a network-isolated container).
check_peers_reachable() {
    local spec="$1"
    local entry rest host
    IFS=',' read -r -a entries <<< "$spec"
    for entry in "${entries[@]}"; do
        entry="${entry//[[:space:]]/}"
        [ -z "$entry" ] && continue
        rest="${entry#*@}"
        host="${rest%%:*}"
        [ "$host" = "$SELF_NAME" ] && continue

        if getent ahostsv4 "$host" >/dev/null 2>&1; then
            return 0
        fi
    done
    return 1
}

main() {
    local spec
    spec="$(parse_peers_spec)"
    if [ -z "$spec" ]; then
        echo "find-leader: no pg_raft.peers configured" >&2
        exit 1
    fi

    if [ "${1:-}" = "--peers-reachable" ]; then
        check_peers_reachable "$spec"
        exit $?
    fi

    local entry id rest host role leader_id leader_host
    IFS=',' read -r -a entries <<< "$spec"

    # First pass: ask peers via raft.status() for the confirmed Raft leader.
    for entry in "${entries[@]}"; do
        entry="${entry//[[:space:]]/}"
        [ -z "$entry" ] && continue
        id="${entry%%@*}"
        rest="${entry#*@}"
        host="${rest%%:*}"
        [ "$host" = "$SELF_NAME" ] && continue

        local status_row
        status_row="$(PGPASSWORD="$REPL_PASSWORD" PGCONNECT_TIMEOUT=2 \
            psql -h "$host" -p 5432 -U "$REPL_USER" -d postgres -tAc \
            "SELECT role, leader_id FROM raft.status();" 2>/dev/null || true)"
        if [ -n "$status_row" ]; then
            role="${status_row%%|*}"
            leader_id="${status_row#*|}"
            if [ "$role" = "leader" ] && is_promoted_primary "$host"; then
                printf '%s\n' "$host"
                exit 0
            fi
            if [ -n "$leader_id" ] && [ "$leader_id" != "0" ]; then
                leader_host="$(host_for_id "$leader_id" "$spec" || true)"
                if [ -n "$leader_host" ] && [ "$leader_host" != "$SELF_NAME" ] && is_promoted_primary "$leader_host"; then
                    printf '%s\n' "$leader_host"
                    exit 0
                fi
            fi
        fi
    done

    # Fallback pass: if pg_raft SQL extension was not created yet, detect a promoted primary peer.
    for entry in "${entries[@]}"; do
        entry="${entry//[[:space:]]/}"
        [ -z "$entry" ] && continue
        rest="${entry#*@}"
        host="${rest%%:*}"
        [ "$host" = "$SELF_NAME" ] && continue

        if is_promoted_primary "$host"; then
            printf '%s\n' "$host"
            exit 0
        fi
    done

    exit 1
}

main "$@"
