# `FTSDB` 使用介绍与运维指南

## 一、快速启动

### 1. 本地内存模式体验
```bash
make build
./bin/ftsdb -listen=:9300 -node-id=ftsdb-1
```

### 2. Linux 生产模式（对接真实 FStore Hot + Cold EC Pool）
```bash
CGO_ENABLED=1 go build -tags="fstore fha" -o bin/ftsdb ./cmd/ftsdb
./bin/ftsdb \
  -listen=:9300 \
  -node-id=ftsdb-1 \
  -fstore-master=10.0.0.10:8090 \
  -fstore-hot-pool=eco-hot \
  -fstore-cold-pool=eco-cold
```

## 二、Metrics HTTP API 参考

```bash
# 1. 写入时序指标
curl -s -X POST http://127.0.0.1:9300/api/v1/write -H 'Content-Type: application/json' -d '{
  "request_id": "m-001",
  "series": [
    {"labels": {"__name__": "fstore_qps", "node": "fs1"}, "samples": [{"t": 1000, "v": 100}, {"t": 2000, "v": 220}]},
    {"labels": {"__name__": "fstore_qps", "node": "fs2"}, "samples": [{"t": 1000, "v": 150}, {"t": 2000, "v": 280}]}
  ]
}'

# 2. 将当前热数据封存为 FTS1 压缩块并下沉 Cold EC Space
curl -s -X POST "http://127.0.0.1:9300/api/v1/admin/seal?cold=true"

# 3. 执行 PromQL 范围/聚合查询（自动跨冷热合并）
curl -s --get http://127.0.0.1:9300/api/v1/query_range \
  --data-urlencode 'query=sum(fstore_qps{node=~"fs1|fs2"})' \
  --data-urlencode 'start=1000' \
  --data-urlencode 'end=2000'
```

## 三、Logs（Loki 兼容）HTTP API 参考

```bash
# 1. 推送日志流
curl -s -X POST http://127.0.0.1:9300/loki/api/v1/push -H 'Content-Type: application/json' -d '{
  "request_id": "l-001",
  "streams": [{
    "stream": {"service": "fmeta", "level": "info"},
    "entries": [{"ts_ns": 1000, "line": "leader elected on shard 1"}]
  }]
}'

# 2. 封存日志冷块至 Cold EC Space
curl -s -X POST "http://127.0.0.1:9300/loki/api/v1/admin/seal?cold=true"

# 3. 查询日志（按标签 + 正文关键字 + 纳秒时间窗口）
curl -s "http://127.0.0.1:9300/loki/api/v1/query_range?service=fmeta&contains=elected&start=0&end=5000"
```

## 四、健康检查与自监控
- `GET /healthz`
- `GET /metrics`（`ftsdb_ingested_samples_total`、`ftsdb_sealed_blocks_total`、`ftsdb_ingested_log_lines_total`）
