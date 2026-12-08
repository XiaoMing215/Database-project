# Phase 8 基准方法

本基准程序是独立的 Release 可执行文件 `tsdb_bench`。它不改变引擎的同步 WAL/Commit Log 持久化语义。每次重复使用新的 `rep-N` 数据库目录；每轮先进行可配置预热，再计时。写入计时包含最终 `Flush()` 和 `Compact()`；短查询模式先完成数据准备，再计时查询。结束后扫描全部生成序列核对总点数、排序和值，并重开数据库再次核对。任何错误导致非零退出，不输出成功结果。

## 运行

```bash
cmake -S . -B build/release -DCMAKE_BUILD_TYPE=Release
cmake --build build/release --config Release
bash scripts/run-bench.sh --binary build/release/tsdb_bench --output /tmp/tsdb-bench-matrix --matrix
bash scripts/run-bench.sh --binary build/release/tsdb_bench --output /tmp/tsdb-bench-soak --soak
```

Windows/PowerShell 使用 `scripts/run-bench.ps1 -Binary build/release/tsdb_bench -Output <new-directory> -Matrix` 或 `-Soak`。输出目录必须不存在，防止复用未知数据库状态。`--matrix` 包含 1/2/4 写线程、batch 1/100/1000/5000、均匀及 80% 热点负载、非法输入、刷盘、1/16 查询线程与 1/10/100/1000 序列选择、短时混合及恢复基线；`--soak` 是三次独立 10 分钟 4 写 16 查，同时周期性 Flush/Compact。两种脚本都保留原始 `results.jsonl` 和每轮数据库目录。

每条 JSON 记录配置、seed、repetition、系统标识、构建模式、点/批/查询吞吐、延迟分位、WAL/Commit Log fsync、分片负载、维护指标、Segment、RSS、CPU、磁盘和恢复信息。`peak_rss_kib` 是 Linux `getrusage` 的单轮进程峰值；每轮以子进程运行，避免前一轮污染。`source_revision` 为 `untracked`，因为本项目目录尚未纳入父仓库 Git 跟踪。

### 阶段耗时

端到端阶段字段使用秒：`stage_open_seconds`、`stage_warmup_seconds`、`stage_preload_seconds`、`stage_workload_seconds`、`stage_final_flush_seconds`、`stage_final_compaction_seconds`、`stage_correctness_seconds`、`stage_close_seconds`、`stage_recovery_open_seconds` 和 `stage_recovery_verify_seconds`。

写入内部阶段使用累计纳秒：`stage_write_queue_ns`、`stage_write_validate_reserve_ns`、`stage_write_id_allocation_ns`、`stage_write_prepare_wall_ns`、`stage_write_commit_wall_ns` 和 `stage_write_apply_publish_ns`。Shard/Commit fsync 耗时仍单独保留，用来区分文件同步与调度/编码开销。

查询将总延迟拆成 `query_open_*`（许可等待、快照和 Segment 定位）与 `query_consume_*`（Cursor Next 消费），并输出 `stage_query_permit_wait_ns`、`stage_query_capture_ns`、`active_queries`、`peak_active_queries`。维护任务输出 `stage_flush_wall_ns`、`stage_compaction_wall_ns` 及执行次数。

所有阶段数据只有在同一条记录的 `correctness=true` 时才有效。程序先在线扫描核对点数、顺序和值，再关闭并重开数据库执行第二次核对；任一核对失败均以非零状态退出，不产生成功记录。定位瓶颈时先比较端到端阶段，再在对应阶段内比较内部累计时间，不能把并行 Shard 的 fsync 累加值直接当作墙钟时间。

后续新增的 `flush_segment_bytes_written`、`compaction_bytes_read`、`compaction_bytes_written` 只统计 Checkpoint 成功发布的文件；失败尝试的 I/O 不计入。它们可用于估算已发布 Segment 的合并写放大，不等于物理设备写入量。

活跃 MemTable 自动刷盘加入后，JSON 还记录 `memtable_soft_bytes`、`memtable_hard_bytes`、`active_memtable_block_bytes`、`write_backpressure_ns`、`automatic_flushes` 和 `automatic_flush_failures`。块字节数不等于进程 RSS。

短矩阵只用于定位；每轮点数和查询数小，系统缓存及宿主活动会使结果波动。脚本报告中位数和范围。按照当前项目决定，不运行一亿点或 4 核/512 MiB 规模验收。
