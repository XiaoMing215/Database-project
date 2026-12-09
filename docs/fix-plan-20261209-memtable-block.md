# 修复方案：MemTable 逐序列块放大（瓶颈 1）

日期：2026-12-09

## 结论（profile 取证）

短规模基线（`mp_write_bench --series 10000 --batch 5000 --initial-records 4000000`，绑定 4 核，DB 在 `/mnt/hdfs3`）：

- 峰值 RSS = **255.8 MiB**（仅 4M 点，即 12 亿目标的 0.033%）。
- 写入吞吐 = 86.9k 点/s。
- perf 热点：`ValidateAndReserve` ~18%、`SeriesBuffer::Append` ~6%、`ScanSegment` ~9%（合并读段）、`WriteSegment` ~6%。
- 每批（20000 点，10000 序列 × 2 点）触发一次刷盘。

## 根因

`SeriesBuffer` 用固定 `std::array<StoredPoint,256>`（8 KiB）作为每序列最小分配单元。
课程负载为稀疏多序列：每批 20000 点覆盖 10000 序列、每序列 2 点，因此每批预留
10000 × 8 KiB = **80 MB**，一次就超过 `memtable_soft_bytes`（64 MiB），导致：

1. 每批即刷盘 → 每次刷盘产出 8 个小 Segment；
2. Segment 爆炸 → Manifest/元数据内存增长；
3. 活跃窗口 window-0 反复全量合并 → 写放大、RSS 与 I/O 长尾。

## 修复

把固定块粒度从 256 点降到 **16 点（512 B）**，引入命名常量 `kMemBlockPoints`。

参照：成熟 TSDB（Prometheus head chunk、InfluxDB Cache）都不会为稀疏序列预留大固定块；
本方案是交接文档所列「降低固定块粒度」的最小实现，等价于固定大小的「小首块」。

预期影响：

- 首批预留 80 MB → **5 MB**；
- 刷盘频率 每 ~1 批 → **每 ~100 批**（软阈值 64 MiB 约在 100 批 × 640 KB 稳态增长后达到）；
- Segment 数量下降 ~100×，合并压力与 RSS 同比例下降。

## 改动范围（仅远端，机械替换）

| 文件 | 改动 |
|---|---|
| `src/phase02_internal.h` | 新增常量 `kMemBlockPoints=16`；`std::array<StoredPoint,256>` ×2 → 常量 |
| `src/phase02_internal.cpp` | `256`→`kMemBlockPoints`、`255`→`kMemBlockPoints-1`（约 12 处） |
| `src/query.cpp` | `pos/256`、`pos%256` → 常量 |
| `src/durable.cpp` | `i/256`、`i%256` → `internal::kMemBlockPoints` |

**不改**：`segment.cpp`/`segment_index.cpp` 的 `256`（磁盘块格式）、`config.cpp` 的 `256`
（`memtable_hard_bytes` 校验下界）、`engine.cpp` 的 `256`（配置长度上限）。

## 不变量保持

- 时间戳严格递增校验、过期边界校验逻辑不变（仅块尺寸改变）。
- `active_block_bytes_` 仍按 `sizeof(std::array<StoredPoint,kMemBlockPoints>)` 统计真实已分配容量，
  hard admission 语义不变。
- 磁盘格式（Segment v1）与 Manifest 格式不变，向后兼容。
- 索引 `i/kMemBlockPoints`、`i%kMemBlockPoints` 处处一致。

## 验证

1. Debug/Release 全量构建。
2. `ctest` 全量（25 项 + `course_benchmark_test`）。
3. 故障注入回归 `phase09_fault_matrix`（≥50 次）。
4. 短规模前后对比（同 4M 配置，比较 RSS / Segment 数 / 写放大 / 吞吐）。
5. 达标后再评估瓶颈 2（活跃窗口合并），最后才跑全量 12 亿。
