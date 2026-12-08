# Phase 6 自动快照与逻辑过期验收

日期：2026-11-20（Asia/Shanghai）。实施前 Phase 1–5 全量回归 7/7 通过。

## 完成行为

`ExpireBefore` 与 WriteBatch 使用同一 mutation 顺序锁。初始 cutoff 为 `int64_t` 最小值、版本 0；同值返回原边界版本且不产生新日志，回退返回 `CutoffRegression`。推进时先持久化 Commit Log `EXPIRE`，再发布边界和版本；之后的写入按新边界校验。Checkpoint V2 保存 cutoff 和对应版本，读取器兼容 V1。

Scan/Aggregate 在接口调用时固定版本、cutoff、MemTable 块引用和 Manifest 代次。Segment 文件在本阶段不回收，旧 Cursor 可继续读取原视图；Close 后释放块引用。完整块统计路径仅在整块位于查询范围及固定 cutoff 之上时启用。

## 实跑结果

| 命令 | 结果 |
| --- | --- |
| `cmake -S . -B build/debug -DCMAKE_BUILD_TYPE=Debug` | 退出码 0 |
| `cmake --build build/debug --config Debug` | 退出码 0 |
| `ctest --test-dir build/debug -C Debug -R phase06 --output-on-failure` | 2/2 通过 |
| `ctest --test-dir build/debug -C Debug --output-on-failure` | 9/9 通过 |

测试覆盖 cutoff 初始/等值/回退/边界，旧与新 Cursor 视图，过期后写入拒绝，Flush 和重启后的边界，只有过期记录的 Checkpoint，EXPIRE 前后独立进程 `_exit`，以及 Close 后旧 MemTable 块引用释放。

复核修复：Checkpoint 发布后清理 MemTable 原先可能申请内存；若分配失败，进程内可能同时保留已发布 Segment 与旧内存点。现改为在 Checkpoint 发布前构造清理结果，发布后无分配地安装。新增 `TSDB_FAIL_CLEAR_PREPARE` 故障注入，验证失败时 Checkpoint 仍为旧代次，随后重试、重启并删除已覆盖的 Commit Log 后，过期边界和新点恰好一次可见。还补测已刷盘数据后的仅元数据推进，以及写入与过期并发顺序。

## 剩余风险

物理删除与部分窗口重写留给 Phase 7。大规模长查询、16 查询线程的内存预算、性能、峰值 RSS、CPU、磁盘占用、WAL 大小和恢复时间：**尚未验证**。本阶段结束按用户要求暂停，不进入 Phase 7。
