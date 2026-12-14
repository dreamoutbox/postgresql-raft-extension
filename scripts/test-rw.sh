#!/usr/bin/env bash
#
# Verify read/write access across all cluster nodes:
#   - Exactly one leader/primary exists and supports BOTH write and read.
#   - Every follower/standby reads the leader's replicated write and REJECTS writes.
#
# Usage:
#   ./scripts/test-rw.sh
#
set -euo pipefail

NODES=(pg1 pg2 pg3)
TABLE_NAME="pg_raft_rw_check"
RUN_TOKEN="rw_$(date +%s)_$$"
FAILURES=0

psql_exec() {
    local node="$1"
    local sql="$2"
    docker exec "$node" psql -U postgres -d postgres -v ON_ERROR_STOP=1 -tAc "$sql"
}

echo "=== Detecting leader and followers ==="
LEADER=""
FOLLOWERS=()

for node in "${NODES[@]}"; do
    in_rec="$(psql_exec "$node" "SELECT pg_is_in_recovery();" 2>/dev/null || true)"
    if [ -z "$in_rec" ]; then
        echo "FAIL: ${node} is unreachable" >&2
        FAILURES=$((FAILURES + 1))
        continue
    fi

    if [ "$in_rec" = "f" ]; then
        if [ -n "$LEADER" ]; then
            echo "FAIL: split-brain detected — both ${LEADER} and ${node} report pg_is_in_recovery() = false" >&2
            FAILURES=$((FAILURES + 1))
        else
            LEADER="$node"
        fi
    else
        FOLLOWERS+=("$node")
    fi
done

if [ -z "$LEADER" ]; then
    echo "FAIL: no primary/leader found among ${NODES[*]}" >&2
    exit 1
fi

echo "Leader:    ${LEADER}"
echo "Followers: ${FOLLOWERS[*]:-(none)}"
echo

# Check Raft role agrees with PostgreSQL role if extension is installed.
raft_leader_role="$(psql_exec "$LEADER" "SELECT role FROM raft.status();" 2>/dev/null || true)"
if [ -n "$raft_leader_role" ] && [ "$raft_leader_role" != "leader" ]; then
    echo "FAIL: ${LEADER} is PG primary but raft.status().role='${raft_leader_role}'" >&2
    FAILURES=$((FAILURES + 1))
fi

echo "=== Testing leader (${LEADER}): expect WRITE=OK, READ=OK ==="
if psql_exec "$LEADER" \
    "CREATE TABLE IF NOT EXISTS ${TABLE_NAME}(id serial PRIMARY KEY, token text NOT NULL, writer text NOT NULL, created_at timestamptz DEFAULT now());" >/dev/null && \
   psql_exec "$LEADER" \
    "INSERT INTO ${TABLE_NAME}(token, writer) VALUES ('${RUN_TOKEN}', '${LEADER}');" >/dev/null; then
    echo "PASS [${LEADER}] write succeeded"
else
    echo "FAIL [${LEADER}] write failed on leader" >&2
    FAILURES=$((FAILURES + 1))
fi

leader_read="$(psql_exec "$LEADER" "SELECT count(*) FROM ${TABLE_NAME} WHERE token = '${RUN_TOKEN}';" 2>/dev/null || echo 0)"
if [ "$leader_read" = "1" ]; then
    echo "PASS [${LEADER}] read succeeded (found token=${RUN_TOKEN})"
else
    echo "FAIL [${LEADER}] read failed or missing written row (count=${leader_read})" >&2
    FAILURES=$((FAILURES + 1))
fi

echo
for node in "${FOLLOWERS[@]}"; do
    echo "=== Testing follower (${node}): expect READ=OK, WRITE=REJECTED ==="

    raft_role="$(psql_exec "$node" "SELECT role FROM raft.status();" 2>/dev/null || true)"
    if [ -n "$raft_role" ] && [ "$raft_role" != "follower" ]; then
        echo "FAIL [${node}] expected raft role 'follower', got '${raft_role}'" >&2
        FAILURES=$((FAILURES + 1))
    fi

    # Wait briefly for streaming replication of the leader's write.
    replicated="0"
    for _ in $(seq 1 20); do
        replicated="$(psql_exec "$node" "SELECT count(*) FROM ${TABLE_NAME} WHERE token = '${RUN_TOKEN}';" 2>/dev/null || echo 0)"
        if [ "$replicated" = "1" ]; then
            break
        fi
        sleep 0.2
    done

    if [ "$replicated" = "1" ]; then
        echo "PASS [${node}] read succeeded (replicated token=${RUN_TOKEN})"
    else
        echo "FAIL [${node}] read failed or leader write did not replicate (count=${replicated})" >&2
        FAILURES=$((FAILURES + 1))
    fi

    write_err=""
    if write_err="$(psql_exec "$node" "INSERT INTO ${TABLE_NAME}(token, writer) VALUES ('${RUN_TOKEN}_bad', '${node}');" 2>&1)"; then
        echo "FAIL [${node}] write UNEXPECTEDLY SUCCEEDED on follower!" >&2
        FAILURES=$((FAILURES + 1))
    else
        first_line="$(printf '%s\n' "$write_err" | head -n 1)"
        echo "PASS [${node}] write rejected as expected (${first_line})"
    fi
done

echo
if [ "$FAILURES" -eq 0 ]; then
    echo "ALL READ/WRITE CHECKS PASSED (leader=${LEADER}, followers=${#FOLLOWERS[@]})"
    exit 0
else
    echo "FAILED: ${FAILURES} check(s) failed" >&2
    exit 1
fi
