# `FTSDB` 文档导航与概要总览

## 1. 概要介绍（Executive Summary）

`FTSDB` 将指标（Metrics）与日志（Logs）统一构建在 [`FStore`](https://github.com/youyou-myheart/FStore) + [`fstore-rsm`](https://github.com/youyou-myheart/fstore-rsm) 的存算分离底座之上，解决传统单机 TSDB/日志集群扩容难、长周期冷存储成本高的痛点：

- **双引擎单进程极简部署**：单二进制 `ftsdb` 同时提供 Prometheus 风格指标读写/PromQL 聚合与 Loki 风格日志推送/过滤。
- **高压缩 `FTS1` 不可变块 + 原生 RS EC 冷分层**：Delta-of-Delta 变长时间戳 + IEEE-754 XOR 浮点差值 + Zlib 压缩（实测较 JSON 压缩 **3× 以上**），封存后直落 **FStore Cold EC Pool**（1.5× 冗余）。
- **三层查询加速**：热 Head **倒排标签索引交集** + 冷块 **512-bit 标签 Bloom 过滤器剪枝（0 RPC 跳过无关冷块）** + **不可变已解码块缓存（含块内倒排）**。

## 2. 目录结构

| 路径 | 职责 |
| :--- | :--- |
| `internal/tsdb/codec.go` | `FTS1` Delta-of-Delta + XOR + Zlib 二进制压缩块编解码 |
| `internal/tsdb/engine.go` | 热 Head 倒排索引、PromQL 解析与执行器、512-bit Bloom 剪枝、不可变块缓存与冷块封存 |
| `internal/logs/engine.go` | Loki 兼容标签日志流存储、Zlib 压缩冷块封存与正文过滤 |
| `cmd/ftsdb` | 统一 HTTP 服务入口（默认 `:9300`） |
| `tests` | E2E、故障注入与 Bloom 剪枝/高基数查询准入测试门禁 |

## 3. 文档地图

- 架构与编码细则 → [architecture.md](architecture.md)
- 特性与查询语法 → [features.md](features.md)
- 测试与 CI 体系 → [testing.md](testing.md)
- 性能分析与优化 → [performance.md](performance.md)
- API 与运维手册 → [usage.md](usage.md)
