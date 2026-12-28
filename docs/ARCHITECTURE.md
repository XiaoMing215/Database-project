# 引擎架构与读写边界

## 单机运行模型

应用或测评程序通过 include/tsdb/engine.h 调用 Engine。单个进程负责数据库目录。四进程导入使用 1 个协调进程和 3 个子进程，协调进程同时生产数据。各进程持有互不重叠的 ID，子批次在屏障处合成一次原子 WriteBatch。教师适配器位于 integration/teacher，独立编译并做接口转换，普通性能测试不经过适配器。

## 写入与提交

1. 对单点和批量写入走统一路径。复制载荷前检查在途字节预算。进入有序变更队列后按调用者输入顺序校验时间戳、过期边界并预留容量，任一非法点导致整批失败。
2. 稳定哈希将同一 ID 映射到固定逻辑分片。默认 8 个分片，4 个共享分片工作线程。各分片将数据写入 WAL 的 PREPARE 记录并同步。
3. 协调者在所有相关分片准备成功后写入全局 Commit Log 的 COMMIT 决定。内存应用完成后发布提交版本。只有 PREPARE 的孤立记录不构成提交。
4. ExpireBefore 与写入使用同一变更顺序，推进过期边界并记录 EXPIRE。新查询过滤过期点，已打开的读视图维持原有边界。

关键路径见 src/engine.cpp、src/durable.cpp、src/phase02_internal.cpp 和 include/tsdb/write_budget.h。默认参数见 include/tsdb/config.h。

## 数据落盘与重启

内存达到阈值后调度后台刷盘。按分片和时间窗口存放不可变 Segment，默认窗口为 1 小时。后台在相同分片与窗口中执行有界合并，先安装文件再发布 Manifest，推进 Checkpoint 后回收安全日志。旧文件需要等待读者释放引用。显式 Flush 和 Compact 等待维护结果。

重启用 META 检查格式和配置，读取检查点及对应 Manifest，关联分片日志与提交决定恢复数据。正常关闭后的重开、强制退出后的恢复和恢复后的正确性查询是三个不同指标。具体实现见 src/manifest.cpp、src/segment.cpp、src/compaction.cpp 和 src/durable.cpp。

## 查询

Scan 取得许可并固定可见数据与过期边界，根据序列索引、时间区间选择块。游标按时间戳、ID 归并内存与磁盘来源，逐点消费。Aggregate 以查询起点对齐窗口，支持 COUNT、SUM、MIN、MAX、AVG。符合快速路径条件的块可使用统计信息，其余按扫描结果分桶。游标结束、关闭或析构时释放读取资源，默认同时允许 16 个查询。见 src/query.cpp 和 src/segment_index.cpp。

这些说明描述实现机制。吞吐、峰值内存和恢复目标以对应版本和规模的实际报告为准。
