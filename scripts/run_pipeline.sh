#!/usr/bin/env bash
set -euo pipefail

PIPELINE_IMAGE="${PIPELINE_IMAGE:-golang:1.24-bookworm}"

if [[ "${PIPELINE_IN_CONTAINER:-0}" != "1" && ! -f "/.dockerenv" ]]; then
  if ! command -v docker >/dev/null 2>&1; then
    echo "ERROR: Docker is required to run this pipeline in Linux container (${PIPELINE_IMAGE}). Native macOS execution is disabled." >&2
    exit 1
  fi
  exec docker run --rm \
    -v "${PWD}:/src" -w /src \
    -v fstore-eco-gomod:/go/pkg/mod \
    -v fstore-eco-gobuild:/root/.cache/go-build \
    -e PIPELINE_IN_CONTAINER=1 \
    -e GOWORK=off \
    -e CGO_ENABLED=1 \
    -e GOPROXY="${GOPROXY:-https://proxy.golang.org,direct}" \
    "${PIPELINE_IMAGE}" \
    bash scripts/run_pipeline.sh
fi

if [[ "$(uname -s)" != "Linux" ]]; then
  echo "ERROR: Pipeline must execute on Linux (got $(uname -s))." >&2
  exit 1
fi

echo "=== Runtime: $(uname -srm) | $(go version) ==="
echo "=== [1/4] go vet ==="
go vet ./...

echo "=== [2/4] Unit Tests (-race) ==="
go test -race -count=1 -v ./internal/...

echo "=== [3/4] E2E, Fault Injection & Acceptance Gate (-race) ==="
go test -race -count=1 -v ./tests/...

echo "=== [4/4] Benchmarks ==="
go test -run=^$ -bench=. -benchmem -benchtime=300ms ./internal/tsdb

echo "=== ftsdb DOCKER LINUX PIPELINE PASS ==="
