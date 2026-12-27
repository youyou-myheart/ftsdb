# `FTSDB` 特性说明文档

## 一、核心特性矩阵

| 模块 | 特性 | 说明 |
| :--- | :--- | :--- |
| **Metrics 写入** | 批量标签序列写入 & 幂等去重 | 支持 `POST /api/v1/write`（含 `request_id` 去重）、O(1) 单调快路径与乱序样本自动归并 |
| **Metrics 查询** | PromQL 子集解析与执行 | 支持 4 种标签匹配算子（`=`, `!=`, `=~`, `!~`）及 6 种聚合/函数（`sum`, `avg`, `min`, `max`, `count`, `rate`） |
| **Metrics 存储** | `FTS1` 高压缩冷块 + Bloom 剪枝 | Delta-of-Delta + XOR + Zlib 压缩（实测 >3×），512-bit 块级 Bloom 过滤器避免无效冷块拉取 |
| **Metrics 缓存** | 不可变冷块缓存（含块内倒排） | 热点历史冷块 0 次 FStore ReadBlob RPC 与 0 次重复解压 |
| **Logs 引擎** | Loki 兼容 Push / Query Range | 支持多标签流匹配、纳秒时间区间过滤与子串过滤，历史日志块同样支持 Zlib 压缩下沉 Cold EC Pool |
| **高可用与恢复** | `fstore-rsm` WAL + Checkpoint | 进程 `SIGKILL` 强杀重启后自动恢复全部未封存热数据与冷块索引，零数据丢失 |

## 二、PromQL 支持语法示例
- 精确与正则标签选择：`fstore_iops{node=~"fs1|fs2",node!="fs2"}`
- 跨序列瞬时聚合：`sum(fstore_qps{role="fserver"})`、`avg(...)`、`min(...)`、`max(...)`、`count(...)`
- Counter 速率计算（含 Counter 重置处理）：`rate(fstore_bytes_total{node="fs1"}[1m])`


---

## v2 生产化增强特性（2026-12）

- **`TSW1` / `LGW1` 零反射二进制 WAL**：TSDB 与 Logs 热写路径全面脱离 JSON 序列化，单写延迟再降 42%。
- **`FTS2` 真 Gorilla 位压缩 + 按 Series 目录 Range-Read**：实现完整 IEEE-754 Gorilla 浮点 XOR 前导/尾随零位压缩与 delta-of-delta 位打包，块尾附带 Series 标签与字节偏移目录，冷查时可按需 `ReadBlobRange` 仅解压命中序列（向下兼容 `FTS1`）。
- **自动 Seal + 多级 Block Compaction + TTL Retention 物理回收**：支持按样本阈值/时间周期自动落冷、多小块合并成 Level-2+ 大块（`CompactBlocks` / `POST /api/v1/admin/compact`），以及按 `Retention` 自动物理删除过期 Block/Log Chunk Blob。
- **扩展 PromQL + 原生 Prometheus / Grafana 兼容**：
  - 支持 `sum/avg/min/max/count by (...)` 与 `without (...)` 分组、`irate`/`increase`/`quantile`、二元算术（`+ - * /`）与 `step` 步长网格重采样；
  - 新增 `POST /api/v1/remote_write`（零依赖纯 Go Snappy + `prompb.WriteRequest` 解码）、`GET /api/v1/query`、`GET /api/v1/labels`、`GET /api/v1/label/{name}/values`、`GET /api/v1/series`。
- **Loki 日志引擎全面对齐 TSDB 优化**：补齐倒排索引、双 512-bit Label + Token/Trigram Bloom 剪枝、`pkg/lru` 缓存，以及完整 **LogQL 解析器**（`{k="v",k=~"re"} |= "inc" != "exc" |~ "re" | json` 与 `count_over_time(...)`）。
- **多 Shard 水平扩展 + 并行冷块查询 + FHA & 治理**：支持 `--shards=N` 哈希分片与 Scatter-Gather 并发查询、冷块 Worker Pool 并发读取、`--authority=fha`、`httpx` 鉴权限流与 `Dockerfile`/`docker-compose.yml`。


---

## v0.3.0 告警与预聚合规则、多 Shard 日志、Loki 实时流与 Helm

- **Prometheus 告警与预聚合规则引擎（`internal/rules`）**：支持 Recording Rules（将 PromQL 聚合结果回写为新指标）与 Alerting Rules（`pending` → `firing` 持续时长判定 + Webhook 告警推送），暴露 `/api/v1/rules`、`/api/v1/rules/eval`、`/api/v1/alerts`。
- **PromQL 深度扩展与 Grafana 原生线格式**：新增 `histogram_quantile(q, ...)`、`topk`/`bottomk`、`stddev`、`abs`/`ceil`/`floor`；`/api/v1/query` 与 `/api/v1/query_range` 支持 `?format=prometheus` 返回标准 `[unixSec, "valueStr"]` 矩阵/向量格式。
- **多 Shard 日志引擎（`ShardedLogEngine`）与 Loki 实时 Tail**：日志写入与 LogQL 查询同样支持 `--shards=N` 水平分片并发 Scatter-Gather，新增 `/loki/api/v1/labels`、`/loki/api/v1/label/{name}/values` 与 `/loki/api/v1/tail`（SSE 实时日志推送）。
- **Kubernetes Helm Chart**：新增 `deploy/helm/` StatefulSet 部署模板。
