#!/usr/bin/env bash
#
# Simulate a network partition by disconnecting or reconnecting a node container
# from the Docker Compose cluster network.
#
# Usage:
#   ./scripts/partition.sh pg1
#   ./scripts/partition.sh isolate pg1
#   ./scripts/partition.sh heal pg1
#
set -euo pipefail

NETWORK_NAME="${PG_RAFT_NETWORK:-postgresql-raft-extension_pg_raft_net}"

usage() {
    echo "Usage: $0 [isolate|heal] <pg1|pg2|pg3>" >&2
    exit 1
}

if [ "$#" -eq 1 ]; then
    ACTION="isolate"
    NODE="$1"
elif [ "$#" -eq 2 ]; then
    ACTION="$1"
    NODE="$2"
else
    usage
fi

case "$ACTION" in
    isolate|disconnect)
        docker network disconnect "$NETWORK_NAME" "$NODE"
        echo "Isolated ${NODE} from ${NETWORK_NAME}"
        ;;
    heal|connect)
        docker network connect "$NETWORK_NAME" "$NODE"
        echo "Reconnected ${NODE} to ${NETWORK_NAME}"
        ;;
    *)
        usage
        ;;
esac
