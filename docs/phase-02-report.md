# Phase 2 分片、MemTable 与校验记录

日期：2026-11-20（Asia/Shanghai）。Phase 1 回归在开始前通过（1/1）。

## 实现

内部 `CommitCoordinator` 用一把 mutation 顺序锁安排校验、reservation、内存追加及过期边界顺序。每个 `series_id` 经稳定哈希进入固定 Shard；每序列使用 256 点固定容量块。批次按调用者顺序校验，整批通过后才设置 reservation。注入 reservation 后、追加前失败时释放全部 reservation，版本和点集不变。内部接口用于 Phase 2 对照测试；对外 `Engine::Put/WriteBatch` 仍返回 `NotImplemented`，因为尚无持久化提交协议。

## 测试证据

| 命令 | 结果 |
| --- | --- |
| `ctest --test-dir build/debug -C Debug --output-on-failure`（实施前） | 退出码 0，Phase 1 为 1/1 |
| `cmake -S . -B build/debug -DCMAKE_BUILD_TYPE=Debug` | 退出码 0 |
| `cmake --build build/debug --config Debug` | 退出码 0 |
| `ctest --test-dir build/debug -C Debug --output-on-failure` | 退出码 0，2/2 |
| `ctest --test-dir build/debug -C Debug -R phase02 --output-on-failure` | 退出码 0，1/1 |

测试覆盖重复、相邻/穿插乱序、跨批次倒序、非法点头尾、空批次、cutoff 回退和等值、边界写入、reservation 后故障、与参考模型对照、4 写者分离序列及同一热点序列竞争。

## 剩余风险

当前内存追加若发生真实分配异常，尚无回滚和明确 `Result` 转换；Phase 3 在 COMMIT 前必须预留 APPLY 容量并建立故障测试，不能把此内存路径直接用于持久化提交。内部快照测试会复制全部数据，不是对外流式查询。写入吞吐、查询吞吐和延迟、峰值 RSS、CPU、磁盘占用、WAL 大小、恢复时间、崩溃故障注入：**尚未验证**。

Phase 2 测试通过后可进入 Phase 3，但需先固化 D1–D4 提交协议。
