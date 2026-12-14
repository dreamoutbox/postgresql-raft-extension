#!/usr/bin/env bash
#
# Build the pg_raft PostgreSQL 18 image and start the 3-node cluster + HAProxy
# in detached mode.
#
# Usage:
#   ./scripts/compose-up.sh
#   ./scripts/compose-up.sh pg1 pg2 pg3
#
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

docker compose up -d --build "$@"
