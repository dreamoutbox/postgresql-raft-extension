#!/usr/bin/env bash
#
# Display a live overview of the pg_raft cluster: container status, per-node
# PostgreSQL & Raft roles/terms/LSNs/HTTP checks, streaming replication, peer
# mesh connectivity, and HAProxy routing targets.
#
# Usage:
#   ./scripts/cluster-info.sh
#
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

NODES=(pg1 pg2 pg3)

node_http_port() {
    case "$1" in
        pg1) echo 18001 ;;
        pg2) echo 18002 ;;
        pg3) echo 18003 ;;
        *)   echo "" ;;
    esac
}

node_state_dir() {
    case "$1" in
        pg1) echo "cluster/node1/raft" ;;
        pg2) echo "cluster/node2/raft" ;;
        pg3) echo "cluster/node3/raft" ;;
        *)   echo "" ;;
    esac
}

psql_node() {
    local node="$1"
    local sql="$2"
    docker exec "$node" psql -U postgres -d postgres -tAc "$sql" 2>/dev/null || true
}

http_status_code() {
    local port="$1"
    local path="$2"
    if command -v curl >/dev/null 2>&1; then
        curl -s -o /dev/null -w '%{http_code}' --max-time 1 "http://127.0.0.1:${port}${path}" 2>/dev/null || echo "down"
    else
        echo "n/a"
    fi
}

echo "=== Containers ==="
docker compose ps --format "table {{.Name}}\t{{.Status}}\t{{.Ports}}" 2>/dev/null || docker compose ps
echo

echo "=== Node Overview ==="
printf "%-5s %-8s %-9s %-9s %-5s %-7s %-10s %-14s %-12s %-12s\n" \
    "NODE" "PG_ROLE" "RAFT_ROLE" "TERM" "LDR" "COMMIT" "HTTP(P/R)" "LSN" "SYNC/RCV" "LAST_ACTION"
printf "%-5s %-8s %-9s %-9s %-5s %-7s %-10s %-14s %-12s %-12s\n" \
    "----" "-------" "---------" "----" "---" "------" "---------" "---" "--------" "-----------"

PRIMARY_NODE=""

for node in "${NODES[@]}"; do
    in_rec="$(psql_node "$node" "SELECT pg_is_in_recovery();")"
    hport="$(node_http_port "$node")"
    p_code="$(http_status_code "$hport" "/primary")"
    r_code="$(http_status_code "$hport" "/replica")"
    http_pair="${p_code}/${r_code}"

    if [ -z "$in_rec" ]; then
        printf "%-5s %-8s %-9s %-9s %-5s %-7s %-10s %-14s %-12s %-12s\n" \
            "$node" "DOWN" "-" "-" "-" "-" "$http_pair" "-" "-" "-"
        continue
    fi

    if [ "$in_rec" = "f" ]; then
        pg_role="PRIMARY"
        PRIMARY_NODE="$node"
        lsn="$(psql_node "$node" "SELECT pg_current_wal_lsn()::text;")"
        sync_info="$(psql_node "$node" "SELECT count(*) || ' streaming' FROM pg_stat_replication WHERE state = 'streaming';")"
    else
        pg_role="STANDBY"
        lsn="$(psql_node "$node" "SELECT COALESCE(pg_last_wal_replay_lsn()::text, '-');")"
        sync_info="$(psql_node "$node" "SELECT COALESCE(status || '<-' || sender_host, 'disconnected') FROM pg_stat_wal_receiver;")"
        [ -z "$sync_info" ] && sync_info="disconnected"
    fi

    raft_row="$(psql_node "$node" "SELECT role, term, leader_id, commit_index, last_action FROM raft.status();")"
    if [ -n "$raft_row" ]; then
        IFS='|' read -r raft_role term leader_id commit_idx last_action <<< "$raft_row"
    else
        raft_role="no-ext"
        term="-"
        leader_id="-"
        commit_idx="-"
        last_action="-"
        state_json="$(node_state_dir "$node")/status.json"
        if [ -r "$state_json" ]; then
            raft_role="$(awk -F'"' '/"role"/ {print $4}' "$state_json" || echo "-")"
            term="$(awk -F'[:, ]+' '/"term"/ {print $3}' "$state_json" || echo "-")"
            leader_id="$(awk -F'[:, ]+' '/"leader_id"/ {print $3}' "$state_json" || echo "-")"
            commit_idx="$(awk -F'[:, ]+' '/"commit_index"/ {print $3}' "$state_json" || echo "-")"
            last_action="$(awk -F'"' '/"last_action"/ {print $4}' "$state_json" || echo "-")"
        fi
    fi

    [ -z "$last_action" ] && last_action="-"
    printf "%-5s %-8s %-9s %-9s %-5s %-7s %-10s %-14s %-12s %-12s\n" \
        "$node" "$pg_role" "$raft_role" "$term" "$leader_id" "$commit_idx" "$http_pair" "$lsn" "$sync_info" "$last_action"
done

echo
if [ -n "$PRIMARY_NODE" ]; then
    echo "=== Streaming Replication (on ${PRIMARY_NODE}) ==="
    docker exec "$PRIMARY_NODE" psql -U postgres -d postgres -c \
        "SELECT application_name, state, sync_state, sent_lsn, flush_lsn, replay_lsn FROM pg_stat_replication ORDER BY application_name;" 2>/dev/null || true

    echo "=== Raft Peer Mesh (on ${PRIMARY_NODE}) ==="
    docker exec "$PRIMARY_NODE" psql -U postgres -d postgres -c \
        "SELECT node_id, host, port, is_self, connected, last_seen FROM raft.peers() ORDER BY node_id;" 2>/dev/null || \
        echo "(pg_raft extension not yet created in postgres DB)"
else
    echo "=== Streaming Replication ==="
    echo "(no active primary detected)"
fi

if docker ps --format '{{.Names}}' | grep -qx 'haproxy'; then
    echo "=== HAProxy Routing ==="
    probe_node="${PRIMARY_NODE:-}"
    if [ -z "$probe_node" ]; then
        for n in "${NODES[@]}"; do
            if docker ps --format '{{.Names}}' | grep -qx "$n"; then
                probe_node="$n"
                break
            fi
        done
    fi
    for label_port in "primary:5000" "replicas:5001"; do
        label="${label_port%%:*}"
        port="${label_port#*:}"
        if [ -n "$probe_node" ]; then
            target="$(docker exec "$probe_node" env PGPASSWORD=postgres PGCONNECT_TIMEOUT=2 \
                psql -h haproxy -p "$port" -U postgres -d postgres -tAc \
                "SELECT COALESCE((SELECT host FROM raft.peers() WHERE is_self), inet_server_addr()::text) || ' (in_recovery=' || pg_is_in_recovery() || ')';" 2>/dev/null \
                || docker exec "$probe_node" env PGPASSWORD=postgres PGCONNECT_TIMEOUT=2 \
                psql -h haproxy -p "$port" -U postgres -d postgres -tAc \
                "SELECT inet_server_addr()::text || ' (in_recovery=' || pg_is_in_recovery() || ')';" 2>/dev/null \
                || echo "unreachable")"
        else
            target="no running pg container to probe"
        fi
        printf "  :%s (%-8s) -> %s\n" "$port" "$label" "$target"
    done
fi
