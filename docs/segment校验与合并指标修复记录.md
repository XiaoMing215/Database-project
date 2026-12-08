# Segment 校验内存与合并指标修复记录

日期：2026-11-21（Asia/Shanghai）。本次只处理两个小问题，不改变 RAW_V1 文件格式、WAL/COMMIT 协议或 Manifest/Checkpoint 发布顺序。

## 仍未解决的主要问题

不同分片的批次写入仍由同一提交锁串行执行；统一内存预算、自动冻结与背压尚未实现；Checkpoint 后 WAL/Commit Log 安全前缀仍未物理回收；Flush、合并和恢复仍有整批/整文件载入内存的路径；自动 Compaction 调度与部分资源指标仍缺失。上一轮已解决维护队列等待指标和待处理队列上限。本次的两个改动只缩小内存复制与可观测性缺口，不能把上述整体要求标记完成。

## 本次解决的两个小问题

1. **Segment 校验额外复制整文件。** 原 `ReadSegment` 在已经读入完整文件后，又用 `Bytes body(b.begin(), b.end()-8)` 复制除校验字段外的全部字节。现改为对原缓冲区的前 `size-8` 字节直接计算相同 FNV-1a 校验；写入端也使用同一哈希函数。这样去掉一次与文件大小成正比的临时内存分配，校验值和格式保持不变。`ReadSegment` 本身仍会把整份文件读入内存，不能据此宣称恢复内存有界。
2. **缺少合并读写字节指标。** `EngineMetrics` 新增已发布 Flush Segment 字节数，以及成功发布的合并任务输入、输出 Segment 字节数。Flush/Compact 在读取相关文件大小后累计局部值，只有 Checkpoint 成功发布才合并到对外指标。无任务的 Compact 不增加计数。benchmark JSON 输出同名字段，可用 `(flush_segment_bytes_written + compaction_bytes_written) / flush_segment_bytes_written` 观察已发布 Segment 的写放大；分母为零时不计算。该指标不包括 WAL、失败尝试、文件系统元数据或额外高水位扫描，不能当作物理设备写入量。

## 验证与范围

- `tests/phase04_segment.cpp` 使用 300 点跨 256 点块边界的 Segment，校验正常读取与数据区篡改后的损坏错误。
- `tests/phase07_compaction.cpp` 使用 7 个点、3 次 Flush，按真实输入/输出文件大小核对两个合并指标；再次执行无任务 Compact，验证计数不变。既有故障测试继续覆盖文件发布与回收。
- 单个新增测试数据库的累计写入均少于 3,000 点；没有执行 Phase 10 的大规模验收。

| 命令 | 结果 |
| --- | --- |
| `cmake --build build/debug --config Debug -j4` | 成功 |
| `ctest --test-dir build/debug -C Debug -R 'phase04_segment|phase07_compaction' --output-on-failure` | 2/2 通过 |
| `ctest --test-dir build/debug -C Debug --output-on-failure` | 17/17 通过 |
| `cmake --build build/release --config Release -j4` | 成功 |
| `ctest --test-dir build/release -C Release --output-on-failure` | 17/17 通过 |
