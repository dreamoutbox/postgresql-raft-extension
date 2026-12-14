#!/usr/bin/env bash
#
# Build the extension builder image and run all C unit tests, GUC validation
# checks, and pg_regress (make installcheck) inside a clean container.
#
# Usage:
#   ./scripts/test.sh
#
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

docker build --target builder -f docker/Dockerfile -t pg-raft-builder:dev .
docker run --rm \
    -v "$ROOT_DIR/test:/tmp/test_src:ro" \
    -v "$ROOT_DIR/scripts/run-regress-in-container.sh:/usr/local/bin/run-regress-in-container.sh:ro" \
    --entrypoint /usr/local/bin/run-regress-in-container.sh \
    pg-raft-builder:dev
