#!/usr/bin/env bash
#
# Run the randomized kill/partition/rejoin soak test under quorum synchronous
# replication, continuously checking single-writer safety and zero lost commits.
#
# Usage:
#   ./scripts/soak.sh
#   ./scripts/soak.sh --minutes 30
#   ./scripts/soak.sh --seconds 120 --seed 7
#
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

exec uv run --project test/integration python test/integration/soak.py "$@"
