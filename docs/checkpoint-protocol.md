# Manifest 与 Checkpoint 发布顺序

维护线程在一个短锁内读取已发布点集与对应 CommitVersion，并记录 Commit Log 和每个 Shard WAL 的安全文件位置。随后按 shard/window 写完 Segment 并同步文件及目录；发布带校验的 `MANIFEST.<generation>` 和 `MANIFEST` 当前代次指针；最后原子发布带同一代次、版本和位置向量的 `CHECKPOINT`。

恢复以有效 CHECKPOINT 指向的 Manifest 和日志代次为准。若在新 Manifest 发布后、Checkpoint 前崩溃，恢复继续使用旧代次并从旧日志重放；未被旧代次引用的新 Segment 是孤儿文件。轮转先把各日志安全偏移后的尾部同步到新代，再发布偏移为零且指向新代的 Checkpoint，最后删除旧代。Checkpoint 发布后，恢复先读取该代次全部 Segment，再重放新代中的后续 COMMIT。单个跨分片批次只会在全部子批次都已进入 Segment 后跨过安全前缀。Phase 7 合并后，启动扫描清理未被有效代次引用的 Segment；运行中旧文件等 Cursor 引用释放后才删除。

Manifest 与 Checkpoint 文本格式均带版本标识和末尾 FNV-1a 校验。Checkpoint V4 在 V3 的高水位信息之外保存活动日志代际；读取器仍接受 V1–V3。文件格式目前只在 Linux/POSIX 上验证。故障注入使用独立进程 `_exit`，覆盖 Segment 完成后、Manifest 前后、日志代际复制、Checkpoint 前后和退休文件删除前后。
