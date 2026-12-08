# Phase 5 范围查询与窗口聚合验收

日期：2026-11-20（Asia/Shanghai）。实施前 Phase 1–4 回归 5/5 通过。

Scan 在调用时固定所选序列的 MemTable 块引用和 Manifest Segment 集合。Segment 通过 Series Directory 和 Block Index 定位相关块，每次最多解码一个 256 点块；各来源以小顶堆按 `(timestamp, series_id)` 输出。Aggregate 复用同一流，按用户 start 分桶、按 `(bucket_start, series_id)` 输出；单 Segment/序列且完整块落在同一桶的安全路径使用块统计，边界情形逐点计算。Cursor 结束或 Close 释放引用。

测试命令：`cmake --build build/debug --config Debug` 退出码 0；`ctest --test-dir build/debug -C Debug -R phase05 --output-on-failure` 2/2 通过。测试与独立参考模型比较五种聚合、范围排序、末窗口、空范围、跨 Segment 同桶；并在游标创建后损坏后续数据块，验证 `Next()` 返回 `CorruptLog`。块统计命中计数在完整块用例中增加。

读取视图对后续写入和 Flush 已固定；过期边界及文件回收下的完整快照语义留给 Phase 6–7。查询吞吐/延迟、峰值 RSS、CPU、磁盘占用和大规模并发游标：**尚未验证**。Segment 元数据数量及打开文件数的硬预算留待资源阶段。
