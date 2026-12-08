# Phase 3 Shard WAL、Commit Log 与恢复验收

日期：2026-11-20（Asia/Shanghai）。上轮失败原因是对外写入返回 `NotImplemented`；本轮已接入同步持久化协议。

## 完成行为

- `Put` 走单点 `WriteBatch`；整批按输入顺序校验，预留内存 APPLY 容量，再分 Shard 同步 PREPARE，最后同步唯一 COMMIT。成功返回版本等于持久化批次号。COMMIT 后内存追加无正常分配路径。
- `NEXTID` 同步保存已分配上界；中止批次留下版本空洞，重启不复用批次号。恢复只重放有完整 PREPARE 的 COMMIT；缺少声明分片、重复/损坏记录或 COMMIT 校验错误时拒绝打开。
- 独立进程 `_exit` 故障点覆盖每个分片 PREPARE 前后、全部 PREPARE 后、COMMIT 后、APPLY 后、PUBLISH 后。COMMIT 前恢复为整批无；COMMIT 后恢复为整批有。

## 运行证据

| 命令 | 结果 |
| --- | --- |
| `cmake -S . -B build/debug -DCMAKE_BUILD_TYPE=Debug` | 退出码 0 |
| `cmake --build build/debug --config Debug` | 退出码 0 |
| `ctest --test-dir build/debug -C Debug -R phase03 --output-on-failure` | 退出码 0，1/1 |
| `ctest --test-dir build/debug -C Debug --output-on-failure` | 退出码 0，3/3 |

测试验证跨 8 分片批次、重启点值与时间戳、版本空洞、重复写拒绝、缺失 PREPARE 和损坏 COMMIT 拒绝。Phase 1 测试按已实现的写入契约更新，Phase 2 内部测试保留。

## 剩余风险

单个日志文件和恢复时读取完整日志是 Phase 3 的小规模初版；1 亿点、512 MiB RSS 和 60 秒恢复目标**尚未验证**。没有 Segment、Manifest 或 Checkpoint，也没有日志截断。真实磁盘掉电的持久化表现、fsync 失败注入和多进程同时打开同一目录尚未验证。写入吞吐、查询吞吐及延迟、峰值 RSS、CPU、磁盘占用、WAL 大小和大规模恢复时间：**尚未验证**。
