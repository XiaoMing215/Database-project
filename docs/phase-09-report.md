# Phase 9 故障恢复强化验收

日期：2026-11-20（Asia/Shanghai）。开始前 Phase 1–8 Debug/Release 功能测试均通过；Phase 8 基线与瓶颈见 `docs/phase-08-report.md`。

## 完成行为

- 69 次独立崩溃矩阵覆盖写入 PREPARE/COMMIT/发布、过期、刷盘、Manifest/Checkpoint、合并与文件删除；每次使用模型 oracle 验证跨分片全有或全无，输出机器可读 JSON。
- 恢复从 Checkpoint 中持久化的 Commit Log 与各 Shard WAL 安全偏移开始读取，拒绝越界偏移；已安全覆盖的日志前缀无需扫描。仍通过有效 COMMIT 关联完整 PREPARE；缺少声明分片的 PREPARE 会明确报错。
- Segment 恢复一次只校验一个文件，并以每序列的时间范围检测跨文件重叠，避免再把全部持久化点合并到一条内存向量。恢复后依然保留已提交时间戳高水位。
- 增加写后未同步的故障注入，区分 PREPARE 确定失败与 COMMIT/EXPIRE 结果未知；故障发生后当前 Engine 拒绝继续写入。

## 实跑证据

| 命令 | 结果 |
| --- | --- |
| `cmake -S . -B build/debug -DCMAKE_BUILD_TYPE=Debug`、`cmake --build build/debug --config Debug -j4` | 成功 |
| `ctest --test-dir build/debug -C Debug -R phase09 --output-on-failure` | 2/2 通过 |
| `bash scripts/run-fault-matrix.sh --binary build/debug/phase09_fault_matrix --output /tmp/tsdb-phase09-matrix-final-20261120` | 69/69 唯一崩溃案例通过，恢复打开时间中位数 1.778 ms、范围 1.345–5.237 ms |
| `ctest --test-dir build/debug -C Debug --output-on-failure` | 17/17 通过 |
| `cmake -S . -B build/release -DCMAKE_BUILD_TYPE=Release`、`cmake --build build/release --config Release -j4` | 成功 |
| `ctest --test-dir build/release -C Release --output-on-failure` | 17/17 通过 |

`recovery_probe` 在 Phase 8 三轮 10 分钟测试保留的数据库上重开、全量扫描并核对了约 97 万、124 万、172 万点；打开时间分别为 129、156、181 ms，探针峰值 RSS 分别约 32、40、52 MiB。该测量使用本阶段新恢复代码，而 Phase 8 原始长测 JSON 使用修改前版本，两者不得作为同配置性能优化前后比率。69 次故障记录的 WAL 大小与每次恢复耗时均在原始 JSON 中。

## 剩余风险

后续缺口修复已将固定日志升级为 CP4 日志代际轮转：新代同步保存 Checkpoint 偏移后的尾部，Checkpoint 发布后删除旧代，并增加轮转前、复制后及 Checkpoint 后崩溃恢复测试。Phase 9 当时关于“日志尚未物理回收”的结论已被该后续修复取代。单个巨大 Segment 的 `ReadSegment` 仍会一次载入整个文件；1 亿点/512 MiB/60 秒恢复目标**尚未验证**。本阶段故障覆盖普通进程退出和应用层同步失败注入，未覆盖真实掉电、文件系统错误或多进程同时打开。PowerShell 解释器当前不可用，`.ps1` 脚本未实跑；Linux 等价脚本已通过。
