# syntax=docker/dockerfile:1
FROM golang:1.24-alpine AS builder
WORKDIR /src
ENV GOPROXY=https://proxy.golang.org,direct
COPY go.mod go.sum* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/ftsdb ./cmd/ftsdb

FROM alpine:3.20
RUN apk add --no-cache ca-certificates tzdata
COPY --from=builder /out/ftsdb /usr/local/bin/ftsdb
EXPOSE 9300
ENTRYPOINT ["/usr/local/bin/ftsdb"]
CMD ["--listen=:9300", "--shards=4", "--auto-seal-samples=50000", "--auto-seal-interval=60s"]
