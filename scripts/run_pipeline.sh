#!/usr/bin/env bash
set -euo pipefail
echo "=== [1/4] go vet ==="
go vet ./...
echo "=== [2/4] Unit Tests (-race) ==="
go test -race -count=1 -v ./internal/...
echo "=== [3/4] E2E, Fault Injection & Acceptance Gate (-race) ==="
go test -race -count=1 -v ./tests/...
echo "=== [4/4] Benchmarks ==="
go test -run=^$ -bench=. -benchmem -benchtime=300ms ./internal/tsdb
echo "=== ftsdb PIPELINE PASS ==="
