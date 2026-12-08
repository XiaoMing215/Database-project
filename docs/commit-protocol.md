# Phase 3 提交协议决策

## 顺序与结果

所有 mutation 经有界队列确定校验和提交顺序。协调线程可收集连续的多个写请求形成提交组；每个请求仍先完整校验，再按队列顺序建立 reservation，并在任何 WAL PREPARE 前预留 APPLY 容量。最多 4 个固定 Shard 工作线程并行处理不同分片；同一 Shard 将组内多个 PREPARE 按版本顺序追加并只同步一次。全部相关 Shard 成功后，Commit Log 按版本顺序追加组内各请求的独立 COMMIT 记录并只同步一次。随后在短状态锁内依次 APPLY 整组并统一开放可见性，再分别返回结果。ExpireBefore 是队列屏障，不与其前后的写请求跨边界成组。

D1：收到成功表示已持久且已发布。进程崩溃或连接中断导致未收到响应时，结果可能已经提交；调用者不能将无响应等同于未提交。D2：组内 COMMIT 同步失败时，整组结果均为 OutcomeUnknown，引擎进入 fatal 并在恢复中确认，不能返回可安全重试的普通失败。D3：全局顺序只用于校验、reservation、版本和发布；WAL 同步不持有数据库全局状态锁。任一 Shard PREPARE 失败时不写组内任何 COMMIT，已写 PREPARE 作为孤儿忽略。D4：一组提交号的已分配上界只同步一次，再按顺序使用其中编号；崩溃后不复用。

## 恢复状态表

| Shard PREPARE | Commit Log COMMIT | 恢复行为 |
| --- | --- | --- |
| 无 | 无 | 无数据 |
| 部分或全部 | 无 | 整批忽略；孤儿日志待清理 |
| 全部有效 | 有效 | 按 batch_id 幂等 APPLY 全部子批次 |
| 缺少声明分片或校验失败 | 有效 | 报持久化损坏，停止服务 |
| 已在内存部分 APPLY | 有效 | 重启从日志重建全批，恰好一次可见 |

WAL 尾部不完整记录不参与重放。COMMIT 前崩溃无数据；COMMIT 后但 PUBLISH 前崩溃全批恢复；COMMIT 同步结果不确定时恢复以有效 COMMIT 记录为权威。

## 当前文件编码与边界

`shard-N/WAL/wal-<generation>.log` 与 `COMMITLOG/commit-<generation>.log` 使用带版本魔数的二进制帧：4 字节魔数、1 字节类型、4 字节小端载荷长度、8 字节载荷 FNV-1a 校验、载荷。PREPARE 载荷含批次号、版本、分片号和逐点数据；COMMIT 载荷含批次号、版本和分片列表。Group Commit 只合并系统调用和 fsync，不合并或改变记录边界。`NEXTID` 对整组上界执行一次临时文件同步、重命名和目录同步。CP4 Checkpoint 保存活动日志代际；轮转时先同步复制安全偏移之后的日志尾部，再发布新 Checkpoint，最后删除旧代。恢复只以 Checkpoint 指向的代际为权威，并清理其他残留代际。
