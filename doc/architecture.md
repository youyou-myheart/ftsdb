# `FTSDB` 架构与详细设计文档

## 一、概要架构

```mermaid
flowchart TD
    Prom["Metrics Writers & PromQL Clients"] --> HTTP["ftsdb HTTP Server (:9300)"]
    Loki["Log Shippers & LogQL Clients"] --> HTTP
    HTTP --> TS["tsdb.Engine<br/>Hot Head (Postings Index) + 512-bit Bloom Pruning + Decoded Block Cache"]
    HTTP --> LG["logs.Engine<br/>Labeled Log Streams + Compressed Log Chunks"]
    TS --> RSM1["fstore-rsm Engine (ftsdb-metrics-0)"]
    LG --> RSM2["fstore-rsm Engine (ftsdb-logs-0)"]
    RSM1 --> Hot[("FStore Hot Pool (3x NVMe)<br/>Group-Commit WAL")]
    RSM2 --> Hot
    TS -->|"SealBlock (FTS1)"| Cold[("FStore Cold Pool (RS EC 1.5x)<br/>Immutable FTS1 Metric Blocks & Log Chunks")]
    LG -->|"SealChunk (Zlib)"| Cold
```

---

## 二、详细设计

### 1. 写入热路径（O(1) 单调快路径 + Greedy Group Commit）
- 写入请求提交至 `fstore-rsm.Engine`，采用 Zero-Linger Greedy Group Commit 落 FStore Hot WAL。
- `tsFSM.Apply` 在追加样本时检测时间戳是否单调递增（`sp.TimestampMS >= lastTS`）：
  - **单调写入（99.9% 场景）**：直接 `append`，时间复杂度 **`O(1)`**；
  - **乱序补录**：自动回退 `sort.Slice` 保障时序严格有序。
- 新序列首次出现时同步维护内存**倒排标签索引** `postings["k=v"] -> set(seriesKey)`。

### 2. `FTS1` 压缩块二进制格式（`internal/tsdb/codec.go`）
- 外层：4 字节 Magic `"FTS1"` + Zlib 压缩流。
- 内层紧凑流：
  - `SeriesCount` (uvarint)
  - 每条序列：`LabelCount` + `[KeyLen, Key, ValLen, Val]` + `SampleCount`
  - 样本编码：首点存绝对 `TimestampMS` (varint)，后续点存 **Delta-of-Delta** `dod = (ts - prevTS) - prevDelta`（等间隔采集下 `dod == 0` 仅占 1 字节！）；浮点值存 `math.Float64bits(v) ^ prevBits` (uvarint)。

### 3. 三层查询加速（`QueryRange`）
1. **热 Head 倒排交集（`selectHeadCandidatesLocked`）**：对所有 `=` 匹配器查找最小倒排列表 `postings["k=v"]`，只遍历极小候选集而非全量序列，将 `O(total_series)` 降为 `O(|smallest_posting|)`。
2. **冷块 512-bit 标签 Bloom 过滤器剪枝**：每个 `BlockMeta` 内嵌 64 字节（`[8]uint64`，4 次独立双哈希探测）的标签对 Bloom 过滤器；查询时先按 `[MinTS, MaxTS]` 过滤时间范围，再对每个 `=` 匹配器执行 `bloomMayContain`——任意未命中直接**零 RPC 跳过该冷块**。
3. **不可变已解码块缓存（`blkCache`）**：FStore Cold Block 不可变，首次读取解压后构建 `cachedBlock{series, postings}` 缓存在 64 块容量的内存缓存中，后续重复冷块查询 **0 次 FStore `ReadBlob` RPC、0 次 Zlib 解压**，并直接在块内倒排索引中定位序列。

### 4. Logs 引擎（`internal/logs`）
- 复用独立 `fstore-rsm` Domain（`ftsdb-logs-0`）提供强一致日志写入与崩溃恢复；历史时间段通过 Zlib 压缩为不可变 `LogChunkMeta` 下沉 Cold EC Pool，查询时按 `[MinNS, MaxNS]` 剪枝并合并冷热日志流。
