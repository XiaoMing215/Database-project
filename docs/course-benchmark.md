# 课程规模 Benchmark 设计（1203）

## 当前审计

现有 `tsdb_bench` 是单进程、多线程 benchmark：写入线程共享一个 `Engine`，查询线程使用查询许可池；每轮输出 JSON，并在结束时做在线扫描、关闭重开和恢复核对。它已经能记录写入/查询延迟分位数、吞吐、WAL/CommitLog fsync、刷盘/合并、RSS、CPU、磁盘、恢复和内部阶段耗时。

数据库目录目前不支持四个进程同时打开。`META` 创建虽采用排他发布，但每个进程拥有独立的协调器、版本分配器、NEXTID、内存表和 WAL 文件描述符；因此把四个进程直接指向同一目录不是安全的并发写入实现。课程要求中的“统一总表”和原子提交，必须先增加跨进程锁/租约、共享 batch barrier、跨进程 Commit Log 以及恢复协议，不能由 benchmark 规避。

## 本次最小改造

- `tsdb_bench --course-plan` 只校验并输出 8e8 初始点、4e8 追加点、2 小时、4 进程、100 个 ID × 100000 点的机器可读计划；不会打开数据库、创建 WAL 或分配大数据。
- `scripts/run-course-benchmark.sh` 默认只生成计划。传入 `--execute` 会明确拒绝当前不安全的多进程执行，避免误触发大规模写入。
- `scripts/perf-course-benchmark.sh` 为后续经过审查的有界实验保留 `perf record -g`、`perf script`、`stackcollapse-perf.pl` 和 `flamegraph.pl` 入口；输出中可将 benchmark 外层计时与引擎内部阶段指标分开。

## 后续实现顺序

1. 先实现数据库级单目录租约与进程身份，拒绝第二个不兼容 writer。
2. 再实现四进程 batch coordinator：共享批次编号、barrier、各 shard 完成信号，Commit Log 仍是唯一 COMMIT 权威；任一 PREPARE 失败整批不可见。
3. 用 200–3000 点的故障/并发测试验证部分 PREPARE、COMMIT 前后、部分 APPLY 和进程退出恢复。
4. 通过 bounded smoke benchmark 验证统计字段和 perf 脚本，再由服务器执行课程规模任务。

因此当前交付的是安全、可重复的 benchmark 计划与分析入口；8e8/1.2e9 规模和四进程共享目录尚未宣称已验证。
