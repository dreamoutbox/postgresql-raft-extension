#!/usr/bin/env bash
#
# Start the 3-node pg_raft cluster and HAProxy in detached mode using the
# ghcr.io/dreamoutbox/pg_raft image. Run ./scripts/build-image.sh first when
# building locally.
#
# Usage:
#   ./scripts/compose-up.sh
#   ./scripts/compose-up.sh pg1 pg2 pg3
#
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

docker compose up -d "$@"
