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
