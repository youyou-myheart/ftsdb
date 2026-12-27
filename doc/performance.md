# `FTSDB` 性能测试、瓶颈分析与优化报告

## 一、瓶颈分析与优化措施

### 瓶颈 1：单调写入延迟高（2.31 ms/op）
- **根因**：初版 RSM 固定 2 ms `BatchLinger` 导致单并发写入必然空等 2 ms；同时 `tsFSM.Apply` 每次追加都对整个 `hs.Samples` 切片执行 `sort.Slice`。
- **优化**：启用 `fstore-rsm` Greedy Zero-Linger 合批 + `tsFSM.Apply` `O(1)` 单调追加快路径（仅检测到乱序样本时才回退排序）。

### 瓶颈 2：高基数查询全表扫描 + 无效冷块全量解压（318 µs / 7,572 allocs）
- **根因**：初版 `QueryRange` 遍历全部 `f.head` 序列，并且只要冷块时间窗口重叠，即使冷块中根本不包含目标 `node="fs-0777"`，也会从 FStore 拉取并 Zlib 解压全部 500 条冷序列。
- **优化**：
  1. 热 Head 启用**最小倒排列表交集**（`selectHeadCandidatesLocked`）；
  2. 每个 `BlockMeta` 附加 **512-bit 标签 Bloom 过滤器**，点查直接 0 RPC 跳过无关冷块；
  3. 命中冷块后通过 **不可变已解码块缓存 + 块内倒排索引** 服务重复查询。

## 二、优化前后实测对比（Apple M1, Go 1.24.4）

| Benchmark | 优化前 (Before) | 优化后 (After) | 提升幅度 |
| :--- | ---: | ---: | :--- |
| `BenchmarkTSDBWriteMonotonic-8` | `2,313,519 ns/op` / `65 allocs` | **`5,314 ns/op`** (~**188,000 samples/s**) / `58 allocs` | **435.4× 提速** |
| `BenchmarkTSDBQueryHighCardinality-8` (1,000 序列点查) | `318,608 ns/op` / `463,562 B` / `7,572 allocs` | **`1,392 ns/op`** / **`943 B`** / **`15 allocs`** | **228.9× 提速**，内存 **`-99.8%`**，分配 **`-99.8%`** |
| `BenchmarkTSDBQueryColdBlock-8` (200 序列冷块查询) | `206,256 ns/op` / `354,206 B` / `2,271 allocs` | **`1,714 ns/op`** / **`1,983 B`** / **`22 allocs`** | **120.3× 提速**，内存 **`-99.4%`**，分配 **`-99.0%`** |
| `TestAcceptanceGateFTSDB` (600 序列 `-race`) | — | **46,435 QPS**，**0 次 Cold `ReadBlob` RPC** | 远超 10,000 QPS 准入门槛 |

## 三、真实 9 节点 FStore 集群联调结果
- 真实 `ftsdb (-tags="fstore fha")` 接入 9 节点 FStore（Hot + Cold 双 Pool），完成 Metrics 写入、Cold `FTS1` 压缩块封存、热尾写入、Loki 日志写入与冷封存、`SIGKILL` 进程强杀与新实例重启，重启后跨冷热 PromQL `sum(fstore_qps{node=~"fs1|fs2"})` 与日志查询 100% 精确返回。
