# Phase 9 故障矩阵

矩阵使用 23 个命名故障点 × 3 个 seed（42、43、44），共 69 次独立子进程 `_exit(77)`。每次创建新数据库，先持久化两个跨 shard 批次并分别 Flush，再由子进程执行目标操作并在指定点退出。父进程重开后核对完整点集、每序列时间戳高水位、有效 Manifest 对应的 Segment 数量，并记录 Shard WAL 与 Commit Log 总字节、恢复打开耗时。原始记录见 `docs/fault-matrix-results.jsonl`；Linux 脚本 `scripts/run-fault-matrix.sh` 会拒绝已有输出目录并验证至少 50 条唯一通过记录。PowerShell 入口为 `scripts/run-fault-matrix.ps1`。

| 类别 | 故障点 | Oracle |
| --- | --- | --- |
| 跨 shard 写入 | `before_prepare_0`、`after_prepare_0`、`before_prepare_1`、`after_prepare_1`、`before_commit` | 新批次全无 |
| COMMIT 后写入 | `after_commit`、`after_apply`、`after_publish` | 新批次全有 |
| 过期 | `before_expire`、`after_expire`、`after_expire_publish` | 前者边界不变；后两者边界前进，旧点逻辑不可见 |
| Flush | `after_segment`、`before_manifest`、`after_manifest`、`before_checkpoint`、`after_checkpoint` | 已提交点全有；只引用有效代次文件 |
| 合并与回收 | `before_compaction_output`、`after_compaction_output`、`before_compaction_manifest`、`after_compaction_manifest`、`after_compaction_checkpoint`、`before_reclaim_delete`、`after_reclaim_delete` | 点集不变；启动清理孤儿文件 |

附加测试 `phase09_recovery` 覆盖 Shard WAL 和 Commit Log 的不完整尾帧截断、已提交 PREPARE/COMMIT 的校验失败、Checkpoint 偏移越界、已安全持久化前缀损坏、PREPARE/COMMIT/EXPIRE 同步失败。PREPARE 同步失败后不得恢复提交；COMMIT/EXPIRE 同步失败返回 `OutcomeUnknown` 并使当前 Engine 进入 fatal，重启后接受全有或全无，但不得部分提交。普通 `_exit` 与故障注入不能替代真实断电测试。
