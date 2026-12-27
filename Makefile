.PHONY: build test test-fstore

build:
	go build -o bin/ftsdb ./cmd/ftsdb

test:
	go test -race -count=1 -v ./...

test-fstore:
	CGO_ENABLED=1 go test -race -count=1 -tags="fstore fha" -v ./...
