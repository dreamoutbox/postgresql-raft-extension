#!/usr/bin/env bash
#
# Build the ghcr.io/dreamoutbox/pg_raft Docker image from docker/Dockerfile.
# Run this before ./scripts/compose-up.sh when building locally.
#
# Usage:
#   ./scripts/build-image.sh
#   ./scripts/build-image.sh --no-cache
#   IMAGE_TAG=v0.1.0 ./scripts/build-image.sh
#
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

IMAGE_NAME="${IMAGE_NAME:-ghcr.io/dreamoutbox/pg_raft}"
IMAGE_TAG="${IMAGE_TAG:-latest}"

docker build -f docker/Dockerfile --target runtime -t "${IMAGE_NAME}:${IMAGE_TAG}" "$@" .
