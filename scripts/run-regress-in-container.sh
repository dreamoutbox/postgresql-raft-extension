#!/usr/bin/env bash
#
# Container-side test runner invoked by scripts/test.sh. Compiles and runs all
# standalone C unit tests, verifies GUC check-hook rejections, boots a temporary
# PostgreSQL 18 instance with pg_raft preloaded, and executes make installcheck.
#
# Usage (inside builder container):
#   /usr/local/bin/run-regress-in-container.sh
#
set -euo pipefail

PGDATA_DIR="/tmp/pg_raft_regress_data"
STATE_DIR="/tmp/pg_raft_regress_state"

assert_invalid_guc() {
    local desc="$1"
    shift
    if gosu postgres postgres -D "$PGDATA_DIR" -c shared_preload_libraries=pg_raft "$@" -C pg_raft.node_id >/dev/null 2>&1; then
        echo "FAIL: expected invalid GUC to be rejected: $desc" >&2
        exit 1
    fi
    echo "PASS: rejected invalid GUC ($desc)"
}

cleanup() {
    gosu postgres pg_ctl -D "$PGDATA_DIR" -m immediate stop >/dev/null 2>&1 || true
    rm -rf "$PGDATA_DIR" "$STATE_DIR"
}
trap cleanup EXIT

cd /build

# Copy mounted test sources into /build/test so pg_regress outputs and chown do
# not touch the host checkout.
if [ -d /tmp/test_src ]; then
    rm -rf /build/test
    cp -a /tmp/test_src /build/test
fi

# Run standalone C unit tests.
gcc -Wall -Wextra -Werror -Isrc test/unit/frame_test.c src/frame.c -o /tmp/frame_test
/tmp/frame_test

gcc -Wall -Wextra -Werror -Isrc test/unit/storage_test.c src/storage.c -o /tmp/storage_test
/tmp/storage_test

gcc -Wall -Wextra -Werror -Isrc test/unit/raft_core_test.c src/raft_core.c -o /tmp/raft_core_test
/tmp/raft_core_test

gcc -Wall -Wextra -Werror -Isrc test/unit/wal_position_test.c src/wal_position.c -o /tmp/wal_position_test
/tmp/wal_position_test

gcc -Wall -Wextra -Werror -Isrc test/unit/dns_test.c src/dns.c -o /tmp/dns_test
/tmp/dns_test

gcc -Wall -Wextra -Werror -Isrc test/unit/raft_cmd_test.c src/raft_cmd.c -o /tmp/raft_cmd_test
/tmp/raft_cmd_test

gcc -Wall -Wextra -Werror -Isrc test/unit/http_test.c src/http_route.c -o /tmp/http_test
/tmp/http_test

gcc -Wall -Wextra -Werror -Isrc test/unit/sync_mode_test.c src/sync_mode.c -o /tmp/sync_mode_test
/tmp/sync_mode_test

rm -rf "$PGDATA_DIR" "$STATE_DIR"
mkdir -p "$PGDATA_DIR" "$STATE_DIR"
chown -R postgres:postgres "$PGDATA_DIR" "$STATE_DIR" /build

gosu postgres initdb -D "$PGDATA_DIR" -U postgres --auth=trust >/dev/null

# Verify GUC check hooks reject malformed configurations.
assert_invalid_guc "missing @" -c "pg_raft.peers=1pg1:7400"
assert_invalid_guc "missing port" -c "pg_raft.peers=1@pg1"
assert_invalid_guc "port out of range" -c "pg_raft.peers=1@pg1:70000"
assert_invalid_guc "duplicate node_id" -c "pg_raft.peers=1@pg1:7400,1@pg2:7400"
assert_invalid_guc "trailing comma" -c "pg_raft.peers=1@pg1:7400,"
assert_invalid_guc "empty state_dir" -c "pg_raft.state_dir="
assert_invalid_guc "conninfo missing {host}" -c "pg_raft.replication_conninfo=port=5432"

cat >> "$PGDATA_DIR/postgresql.conf" <<EOF
shared_preload_libraries = 'pg_raft'
pg_raft.node_id = 1
pg_raft.peers = '1@127.0.0.1:7400,2@127.0.0.1:7401'
pg_raft.listen_port = 7400
pg_raft.state_dir = '${STATE_DIR}'
pg_raft.election_timeout_ms = 1500
pg_raft.heartbeat_ms = 150
EOF

gosu postgres pg_ctl -D "$PGDATA_DIR" -l /tmp/pg_regress.log -w start

if ! gosu postgres make installcheck PGUSER=postgres; then
    echo "--- regression.diffs ---" >&2
    cat /build/test/regress/regression.diffs >&2 || true
    echo "--- postgres log ---" >&2
    cat /tmp/pg_regress.log >&2 || true
    exit 1
fi
