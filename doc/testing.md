# `FTSDB` 测试体系文档

## 一、五层测试矩阵

| 层级 | 命令 / 位置 | 覆盖范围 |
| :--- | :--- | :--- |
| **1. 单元测试 (UT)** | `make ut` (`./internal/...`) | `FTS1` 压缩比（断言 `>= 3.0×` vs JSON）与坏 Magic 拦截、PromQL 全算子/聚合解析、冷热合并、`rate` 计算、Loki 日志过滤 |
| **2. 端到端测试 (E2E)** | `make e2e` (`./tests/...`) | Metrics 乱序写入 + Cold 封存 + 全部 5 种聚合（`sum/avg/min/max/count`）+ Logs 封存 + 正常关闭冷重启校验 |
| **3. 故障与混沌测试 (Fault)** | `make fault` (`./tests/...`) | 瞬态 WAL `Append` 注入失败 + 幂等重试、Cold Block 封存失败保护热样本不丢、硬崩溃切主恢复 |
| **4. 准入测试门禁 (Gate)** | `make gate` (`./tests/...`) | 600 序列（300 冷 + 300 热）高基数点查：强制验证 **512-bit Bloom 剪枝命中 0 次 Cold `ReadBlob` RPC** 且查询吞吐 `>= 10,000 QPS` |
| **5. CI 流水线 & 真实 9 节点 FStore** | `make pipeline` / `.github/workflows/ci.yml` / `fstore-ecosystem-onebox.py` | 真实 `ftsdb` 二进制接入 9 节点 FStore → 写指标/日志 → Cold 封存 → **`SIGKILL` 强杀重启** → 跨冷热 PromQL `sum` 与 Loki 查询校验 |

## 二、运行命令

```bash
# 本地完整流水线
make pipeline

# 分层执行
make ut && make e2e && make fault && make gate && make bench
```
