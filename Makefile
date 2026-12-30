.PHONY: build vet ut e2e fault gate bench pipeline test-fstore

build:
	mkdir -p bin
	go build -buildvcs=false -o bin/ftsdb ./cmd/ftsdb

vet:
	go vet ./...

ut:
	go test -race -count=1 -v ./internal/...

e2e:
	go test -race -count=1 -v -run TestE2E ./tests/...

fault:
	go test -race -count=1 -v -run TestFault ./tests/...

gate:
	go test -race -count=1 -v -run TestAcceptanceGate ./tests/...

bench:
	go test -run=^$ -bench=. -benchmem -benchtime=500ms ./internal/tsdb

pipeline:
	bash scripts/run_pipeline.sh

test-fstore:
	CGO_ENABLED=1 go test -race -count=1 -tags="fstore fha" -v ./...
