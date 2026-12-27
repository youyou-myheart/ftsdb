# `FTSDB` — Cloud-Native Time-Series & Log Observability Engine on `FStore` + `fstore-rsm`

`FTSDB` 是基于 [`FStore`](https://github.com/youyou-myheart/FStore) 与 [`fstore-rsm`](https://github.com/youyou-myheart/fstore-rsm) 构建的存算分离时序指标（Metrics / PromQL）与日志（Logs / Loki）统一观测存储引擎，可直接作为 `FStore / fos / FFS / vecdb / FStream` 全家桶的自托管监控后端。

## 文档目录（`doc/`）

| 文档 | 内容说明（概要 + 详细） |
| :--- | :--- |
| [doc/README.md](doc/README.md) | 项目概要总览、双引擎架构速查与文档导航 |
| [doc/architecture.md](doc/architecture.md) | 倒排标签索引、512-bit 块级 Bloom 剪枝、`FTS1` 压缩块编码、不可变块缓存与冷热 EC 分层详细设计 |
| [doc/features.md](doc/features.md) | 特性总览矩阵、PromQL 支持范围、Loki 日志查询与冷热一致性边界 |
| [doc/testing.md](doc/testing.md) | UT / CI 流水线 / 准入测试门禁 / E2E / 故障注入与真实 9 节点 FStore `SIGKILL` 演练手册 |
| [doc/performance.md](doc/performance.md) | 性能剖析与优化报告（单调写 **435× 提速**，高基数点查 **229× 提速**，冷块查询 **120× 提速**） |
| [doc/usage.md](doc/usage.md) | 快速启动、完整 Prometheus/Loki HTTP API 示例、Linux FStore 生产部署与运维指南 |

## 快速开始

```bash
# 运行完整本地 CI 流水线（vet + UT + E2E + Fault + Gate + Bench）
make pipeline

# Linux 真实 FStore + FHA 编译
CGO_ENABLED=1 go build -tags="fstore fha" -o bin/ftsdb ./cmd/ftsdb
```
