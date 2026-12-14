#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -lt 1 ]; then
    echo "Usage: $0 <pg1|pg2|pg3> [psql args...]" >&2
    exit 1
fi

NODE="$1"
shift

exec docker exec -i "$NODE" psql -U postgres -d postgres "$@"
