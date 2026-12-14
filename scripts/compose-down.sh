#!/usr/bin/env bash
#
# Stop and remove the Docker Compose cluster containers while preserving
# PostgreSQL data volumes and Raft state.
#
# Usage:
#   ./scripts/compose-down.sh
#   ./scripts/compose-down.sh -v
#
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

docker compose down "$@"
