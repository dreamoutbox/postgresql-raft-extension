#!/usr/bin/env bash
#
# Build the pg-raft-pg18:dev Docker image via docker compose.
#
# Usage:
#   ./scripts/build-image.sh
#   ./scripts/build-image.sh --no-cache
#
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

docker compose build "$@"
