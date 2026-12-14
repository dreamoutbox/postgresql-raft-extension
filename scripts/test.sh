#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

docker build --target builder -f docker/Dockerfile -t pg-raft-builder:dev .
docker run --rm --entrypoint /usr/local/bin/run-regress-in-container.sh pg-raft-builder:dev
