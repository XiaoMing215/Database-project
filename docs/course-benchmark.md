# 课程规模 Benchmark 设计（1203）

## 当前审计

现有 `tsdb_bench` 是单进程、多线程 benchmark：写入线程共享一个 `Engine`，查询线程使用查询许可池；每轮输出 JSON，并在结束时做在线扫描、关闭重开和恢复核对。它已经能记录写入/查询延迟分位数、吞吐、WAL/CommitLog fsync、刷盘/合并、RSS、CPU、磁盘、恢复和内部阶段耗时。

数据库目录目前不支持四个进程同时打开。`META` 创建虽采用排他发布，但每个进程拥有独立的协调器、版本分配器、NEXTID、内存表和 WAL 文件描述符；因此把四个进程直接指向同一目录不是安全的并发写入实现。课程要求中的“统一总表”和原子提交，必须先增加跨进程锁/租约、共享 batch barrier、跨进程 Commit Log 以及恢复协议，不能由 benchmark 规避。

## 四进程统一总表的落地协议

这里的“统一总表”是一个逻辑表，不是四个进程各自维护的四份独立数据库。物理上仍按稳定 hash 将点路由到 shard WAL；查询通过 Manifest 和 CommitVersion 看到统一的已提交集合。

1. 数据库目录增加进程租约文件。打开数据库时使用 `flock`/等价的内核锁登记进程身份；锁只保护协调元数据，不把整个写入过程变成一个长期全局锁。异常退出后由内核释放租约。
2. 四个 writer 进程只生成 batch，并将完整 batch 发送给共享 coordinator。coordinator 维护一个短生命周期的 batch barrier：收齐本轮各进程 batch 或达到超时后，一次性校验、按 shard 分组并分配唯一 batch id/CommitVersion。
3. 每个 shard 的 PREPARE 仍写入独立 WAL，但由 coordinator 持有跨进程互斥的提交元数据锁；所有 PREPARE 完成后只追加一个全局 COMMIT 决定。COMMIT 前任何失败都释放 reservation，整批不可见。
4. shard 完成信号只表示 APPLY 已完成，不能替代 COMMIT。全部声明 shard 到达 barrier 后才发布版本；查询只读取已发布版本，因此不会依赖 `nextid` 推断可见性。
5. 进程间共享状态只使用固定大小的原子计数器/事件（batch 已提交、shard 完成、取消标记）；点数据通过批量 IPC 或共享环形缓冲传递，避免每点锁和频繁系统调用。原子变量不承担持久化职责，崩溃恢复仍以 WAL 校验和 Commit Log 为准。
6. 恢复时 coordinator 扫描所有 PREPARE 并按 COMMIT 关联；缺少任一 shard PREPARE 的 COMMIT 视为损坏，禁止部分恢复。一个进程在 COMMIT 后退出不能 ABORT，其他进程必须完成 APPLY 或进入明确 fatal 状态。

因此不能用“对同一张文件做 atomic append”替代上述协议：它无法同步序列的 `committed_last_timestamp`/reservation，也无法保证跨多个 shard 的全有或全无。实现顺序应是租约与 coordinator、故障注入测试、再开放四进程 benchmark；在此之前 `run-course-benchmark.sh --execute` 必须继续拒绝。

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

## 当前已实现的小规模验证器

`mp_write_bench` 实现了四个独立进程的安全 coordinator 模式：父进程既是第一个 writer 又拥有唯一 `Engine`，另外三个子进程通过 batch 管道发送数据。父进程每轮收齐四个 batch 后再调用现有 `WriteBatch`，随后 Flush、扫描并关闭重开验证恢复。coordinator 还持有数据库目录旁的非破坏性租约锁，防止两个 coordinator 同时运行。它验证的是进程隔离、batch barrier、统一逻辑表和现有持久化协议，不代表四个进程直接并行写 WAL。

示例：

```bash
cmake -S . -B build/debug -DCMAKE_BUILD_TYPE=Debug
cmake --build build/debug --target mp_write_bench
bash scripts/run-mp-smoke.sh build/debug/mp_write_bench /tmp/tsdb-mp-smoke
```

本次小规模运行使用 4 进程、5 轮、每批 10 点，共 200 点，输出 `visible_points=200`、`recovered_points=200`、`correctness=true`。课程规模任务仍未运行。

Debug 和 Release 构建均已通过该 smoke；Release 运行同样得到 200 个可见点和 200 个恢复点，正确性为 `true`。
