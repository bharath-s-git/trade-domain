#!/usr/bin/env bash
# Builds the pinned dbt/Python image (Dockerfile) and tags it with the
# short commit SHA -- the same image local `scripts/validate.sh`/`test.sh`
# runs are supposed to run inside, and the one CI builds (or pulls a cached
# layer of) fresh on every workflow run, so both environments stay
# identical by construction rather than by convention.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

TAG="trade-platform:$(git rev-parse --short HEAD)"
docker build -t "$TAG" .
echo "Built $TAG"
