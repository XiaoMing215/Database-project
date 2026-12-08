# Phase 7 Compaction 与物理回收验收

日期：2026-11-20（Asia/Shanghai）。实施前 Phase 1–6 全量回归 9/9 通过。

## 完成行为

- `Compact()` 由维护线程执行。任务按 shard 与 time window 分组；多个 Segment 合并为一个不可变文件。完全过期的窗口不生成新文件，部分过期窗口重写时过滤边界以下的点。任务在任何读取前校验所有输入属于同一 shard/window。
- 新 Segment 同步完成后发布 Manifest，再发布 Checkpoint；之后才把被替换文件列为 retired。Cursor 持有已打开的 Segment 文件描述符，运行中回收器仅在无捕获过程、无 Cursor 引用时删除旧文件。重启按有效 Checkpoint 的 Manifest 清理孤儿或已退休 Segment。
- Checkpoint V3 保存每序列最后已提交时间戳，兼容读取 V1/V2；完整删除窗口后仍保留写入顺序状态。Commit Log 与 Shard WAL 保留，后续阶段再做安全回收。

## 实跑证据

| 命令 | 结果 |
| --- | --- |
| `cmake -S . -B build/debug -DCMAKE_BUILD_TYPE=Debug` | 退出码 0 |
| `cmake --build build/debug -j4` | 退出码 0 |
| `ctest --test-dir build/debug -C Debug -R phase07 --output-on-failure` | 2/2 通过 |
| `ctest --test-dir build/debug -C Debug --output-on-failure` | 11/11 通过 |

测试覆盖任务分组和非法跨窗口任务、多轮 Flush 后合并前后点集对照、旧 Cursor 持续读取及延迟回收、部分窗口的实际点过滤、整窗口删除和重启、崩溃发生在输出/Manifest/Checkpoint/删除前后时的完整恢复及孤儿清理。

## 剩余风险

当前合并显式调用，尚无持续调度策略和资源 token；大窗口合并会一次读取任务全部点，512 MiB RSS 与 4 写 16 查压力下的预算**尚未验证**。回收删除失败会在维护线程下次轮询重试，尚无可观测指标。多进程同时打开一个数据库目录不受支持。写入/查询吞吐及延迟、峰值 RSS、CPU、磁盘占用、WAL 大小、大规模恢复时间、50 次故障注入和 1 亿点目标：**尚未验证**。这些不计入本阶段通过结论。
