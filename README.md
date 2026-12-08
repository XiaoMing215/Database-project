# Project 2 时序数据库

单机 C++20 时序数据库。支持 `Put`、原子 `WriteBatch`、流式 `Scan`、五种窗口 `Aggregate`、`ExpireBefore`、显式 `Flush` 与 `Compact`。数据库目录包含固定配置的 `META`、各分片 WAL、全局 Commit Log、不可变 Segment、Manifest 和 Checkpoint。只有 Commit Log 的有效 COMMIT 决定才会恢复跨分片批次。

## 构建与测试

```bash
cmake -S . -B build/debug -DCMAKE_BUILD_TYPE=Debug
cmake --build build/debug --config Debug
ctest --test-dir build/debug -C Debug --output-on-failure

cmake -S . -B build/release -DCMAKE_BUILD_TYPE=Release
cmake --build build/release --config Release
ctest --test-dir build/release -C Release --output-on-failure
```

公开头文件位于 `include/tsdb/`，链接 CMake 目标 `tsdb`。使用 `Engine::Open(directory, Config{shard_count, window_ms})` 创建或打开数据库；打开已有库时配置必须与 `META` 一致。默认 8 个逻辑分片、1 小时时间窗口。扫描和聚合返回 Cursor，调用 `Next()` 至结束或 `Close()` 以释放读取视图。写入要求同一序列时间戳按输入顺序严格递增，查询范围是 `[start,end)`。

运行时配置 `query_concurrency_limit` 默认是 16。每个 Scan/Aggregate Cursor 从构造读取视图开始占用一个查询许可，到自然结束、`Close()` 或析构时释放；超过上限的查询在入口等待，避免同时展开过多 Segment 元数据和读取源。它与单查询及并发查询引用字节预算共同生效。

`Flush()` 和 `Compact()` 在维护线程执行并等待结果；正常关闭会等待该线程收敛。当前实现面向单进程独占数据库目录，不提供网络服务、标签索引或历史点更新。

## 基准与验收

```bash
bash scripts/run-bench.sh --binary build/release/tsdb_bench --output /tmp/tsdb-bench --matrix
bash scripts/run-bench.sh --binary build/release/tsdb_bench --output /tmp/tsdb-soak --soak
bash scripts/run-fault-matrix.sh --binary build/debug/phase09_fault_matrix --output /tmp/tsdb-faults
```

所有脚本拒绝覆盖已有输出目录，保留数据库和机器可读 JSON。benchmark 在输出成功结果前执行在线正确性扫描、关闭重开和恢复后再次核对。JSON 将端到端流程拆分为打开、预热、预加载、工作负载、最终 Flush、Compaction、正确性核对、关闭、恢复打开和恢复核对，并记录引擎内部写入与查询阶段。按照当前项目决定，不运行一亿点或 4 核/512 MiB 规模验收。

## 当前限制

本项目尚未支持多进程同时打开同一数据库目录。Segment 合并按 shard/window 执行，但 Compaction 流式内存上限、完整 immutable MemTable 队列和统一资源管理仍未完成。性能分析只使用受控小规模 benchmark，不运行已永久排除的规模验收。

课程 1203 规模 benchmark 的安全计划入口为 `scripts/run-course-benchmark.sh`；它默认只输出 8e8/4e8/2 小时/4 进程/查询规格的 JSON 计划，不打开数据库。当前数据库仍是单进程目录所有者，脚本会拒绝直接执行四进程共享目录。后续有界实验可使用 `scripts/perf-course-benchmark.sh` 采集 `perf` 和 Flame Graph 输入，详见 `docs/course-benchmark.md`。
