# Phase 4 Segment、Manifest 与 Checkpoint 验收

日期：2026-11-20（Asia/Shanghai）。实施前 Phase 1–3 回归 3/3 通过。

## 实现

新增 RAW_V1 不可变 Segment、Series Directory、Block Index 与完整性校验；单 Engine 维护线程执行显式 Flush。Flush 捕获已提交视图后释放写入锁，再执行文件编码、同步、Manifest 发布及 Checkpoint 推进。恢复按 Checkpoint 代次读取 Segment，随后重放较新 COMMIT；旧日志和旧 Segment 暂不删除。

## 测试

`cmake -S . -B build/debug -DCMAKE_BUILD_TYPE=Debug` 退出码 0；`cmake --build build/debug --config Debug` 退出码 0。`ctest --test-dir build/debug -C Debug -R phase04 --output-on-failure`：2/2 通过。完整回归：5/5 通过。

测试覆盖负时间戳窗口归属、跨 256 点块边界、损坏 Segment 校验、跨 shard/window 刷盘重开、并发写入与刷盘、Manifest/Checkpoint 发布前后独立进程故障注入。每个故障点恢复后均得到完整已提交点集。

## 剩余风险

当前 Flush 通过复制已提交点集形成冻结视图，内存不会在刷盘后回收；重启也把 Segment 重新加载到内存。1 亿点容量、512 MiB RSS、60 秒恢复、自动阈值触发、WAL 安全删除尚未验证或实现。写入/查询吞吐和延迟、峰值 RSS、CPU、磁盘占用、WAL 大小及大规模恢复时间：**尚未验证**。后续阶段需要迭代读取与统一资源预算。
