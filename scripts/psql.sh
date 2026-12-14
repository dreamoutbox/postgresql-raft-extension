#!/usr/bin/env bash
#
# Open an interactive psql session or execute SQL against a running cluster
# node container as the postgres superuser.
#
# Usage:
#   ./scripts/psql.sh pg1
#   ./scripts/psql.sh pg1 -c "SELECT * FROM raft.status();"
#   ./scripts/psql.sh pg2 -tAc "SELECT pg_is_in_recovery();"
#
set -euo pipefail

if [ "$#" -lt 1 ]; then
    echo "Usage: $0 <pg1|pg2|pg3> [psql args...]" >&2
    exit 1
fi

NODE="$1"
shift

exec docker exec -i "$NODE" psql -U postgres -d postgres "$@"
