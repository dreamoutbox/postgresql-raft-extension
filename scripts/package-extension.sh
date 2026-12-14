#!/usr/bin/env bash
#
# Build pg_raft inside the PostgreSQL 18 builder stage and package the compiled
# shared library and SQL/control files into a versioned tarball + SHA256SUMS
# suitable for GitHub Releases and non-Docker PostgreSQL 18 servers.
#
# Usage:
#   ./scripts/package-extension.sh
#   ./scripts/package-extension.sh v0.1.0
#   ./scripts/package-extension.sh v0.1.0 dist
#
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

VERSION="${1:-dev}"
OUT_DIR="${2:-dist}"

# Normalize host architecture name for release artifact naming.
normalize_arch() {
    case "$(uname -m)" in
        x86_64)  printf 'amd64\n' ;;
        aarch64|arm64) printf 'arm64\n' ;;
        *) uname -m ;;
    esac
}

ARCH="$(normalize_arch)"
# Sanitize version string in case a branch name contains slashes (e.g. feat/x).
SAFE_VERSION="${VERSION//\//-}"
ARCHIVE_NAME="pg_raft-${SAFE_VERSION}-pg18-linux-${ARCH}.tar.gz"
BUILDER_TAG="pg-raft-builder:pkg"

STAGE_DIR="$(mktemp -d)"
CONTAINER_ID=""

cleanup() {
    if [ -n "$CONTAINER_ID" ]; then
        docker rm -f "$CONTAINER_ID" >/dev/null 2>&1 || true
    fi
    rm -rf "$STAGE_DIR"
}
trap cleanup EXIT

docker build --target builder -f docker/Dockerfile -t "$BUILDER_TAG" .

CONTAINER_ID="$(docker create "$BUILDER_TAG")"

mkdir -p "$STAGE_DIR/pg_raft/lib" "$STAGE_DIR/pg_raft/extension" "$OUT_DIR"

docker cp "${CONTAINER_ID}:/usr/lib/postgresql/18/lib/pg_raft.so" "$STAGE_DIR/pg_raft/lib/pg_raft.so"
docker cp "${CONTAINER_ID}:/usr/share/postgresql/18/extension/pg_raft.control" "$STAGE_DIR/pg_raft/extension/pg_raft.control"

# Copy all versioned SQL install/upgrade scripts produced by make install.
for sql_file in sql/pg_raft--*.sql; do
    base="$(basename "$sql_file")"
    docker cp "${CONTAINER_ID}:/usr/share/postgresql/18/extension/${base}" "$STAGE_DIR/pg_raft/extension/${base}"
done

tar -C "$STAGE_DIR" -czf "${OUT_DIR}/${ARCHIVE_NAME}" pg_raft

(
    cd "$OUT_DIR"
    sha256sum "$ARCHIVE_NAME" > SHA256SUMS
)

echo "Packaged ${OUT_DIR}/${ARCHIVE_NAME}"
cat "${OUT_DIR}/SHA256SUMS"
