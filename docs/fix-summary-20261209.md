# 性能修复总结（2026-12-09）

从 `HANDOFF-2026-12-09.md`（基线失败：8 亿点后 RSS 超 1 GiB）接手，完成两处瓶颈修复。

## 瓶颈 1：MemTable 逐序列块放大（提交 d273b15）

固定 256 点（8 KiB）块导致稀疏序列每批预留 80 MB，一批即触发软刷盘，
产生海量小 Segment。

- 修复：固定块 256 → 16 点（512 B），引入 `internal::kMemBlockPoints`。
- 依据：Prometheus head chunk / InfluxDB Cache 都不为稀疏序列预留大固定块。

## 瓶颈 2：活跃窗口无界合并（提交 da659fb、cab15d0）

全部点落在单一 1 小时窗口，原 `PlanCompactions` 每次合并整窗并物化，
窗口随数据增长到数 GB，RSS 与写放大失控。

- da659fb：新增 `Config::compaction_max_input_bytes`（默认 64 MiB），
  改为 size-bounded fan-in（只合并最小的一批、总字节在上限内）。
- cab15d0：`RunCompaction` 去掉 ReadSegment→再拷贝的双重物化，改为
  `ScanSegment` 直接追加；上限降到 32 MiB。

## 短规模对比（mp_write_bench，10000 序列 × 5000 点/进程，4 核）

| 指标 | 修复前 | 修复后(40M) |
| --- | --- | --- |
| 4M 峰值 RSS | 255.8 MiB | 180.3 MiB |
| 40M 峰值 RSS | 410.2 MiB | **276.0 MiB** |
| 40M 吞吐 | 111.9k pts/s | **127.3k pts/s** |
| 40M flush+compact | 28.1s | 17.8s |
| 40M coordinator 等待 | — | -87.6% |

正确性：Debug/Release 各 25/25 通过，含 69 次故障注入。

## 全量验收（进行中）

- 命令：`mp_write_bench --course`（8 亿初始 + 4 亿追加/2 小时 + 100 ID×100k 查询）。
- 输出：`/mnt/hdfs3/gp7-project2-course-20261209/`。
- RSS 看门狗阈值 460000 KiB（~449 MiB），超限即终止，避免跑飞。
- 启动：2026-12-09T18:45:20，提交 `cab15d0`。

## 遗留/后续

- 恢复（reopen）在 40M 点约 13s，随点数线性增长（12 亿约 7 分钟），
  原因是 open 时全量扫描 Segment 重建 `min_timestamp` 与逐序列范围。
  1 亿点下约 33s，仍满足 60s 目标；如需优化可把 `min_timestamp` 序列化进
  Manifest v2 并跳过全量扫描（未做，属格式变更）。
