# `FTSDB` — Cloud-Native Time-Series & Log Observability Engine on `FStore` + `fstore-rsm`

`FTSDB` 是基于 [`FStore`](https://github.com/youyou-myheart/FStore) 与 [`fstore-rsm`](../fstore-rsm) 构建的存算分离时序指标（Metrics）与日志（Logs）统一观测引擎，可直接作为 `FStore / fos / FFS / vecdb / FStream` 全家桶的自托管监控后端。

## 核心架构特性

- **双引擎合一（Metrics + Logs）**：
  - **Metrics 引擎 (`internal/tsdb`)**：支持 Prometheus 风格标签写入、倒排标签索引（`=`, `!=`, `=~`, `!~`）、PromQL 子集查询（Instant / Range、`sum`/`avg`/`min`/`max`/`count` 聚合与 `rate`）、**Delta-of-Delta + Zlib 紧凑块编码**。
  - **Logs 引擎 (`internal/logs`)**：兼容 Loki Push/Query Range 接口，支持流标签匹配与正文过滤（包含/排除/正则）。
- **不可变时间窗口封存 + FStore 原生 RS EC 冷分层**：
  - 热写入经 `fstore-rsm` Group-Commit WAL 实时落盘保证零丢数；
  - 历史时间窗口一键/自动封存为不可变 Block Blob 下沉至 **FStore Cold RS EC Space**（1.5× 冗余），查询按 `[MinTS, MaxTS]` 精确剪枝并透明合并冷热数据。
- **零丢数崩溃恢复**：节点重启后从 FStore Checkpoint + WAL 精确恢复全部热 Head、冷块索引与日志流。

## 快速运行

```bash
go test -race -v ./...
CGO_ENABLED=1 go test -race -tags="fstore fha" -v ./...
```
