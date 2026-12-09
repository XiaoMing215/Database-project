# TSDB 遗留问题分析与优化方案（只读分析）

> 范围：单机、磁盘持久化、C++20 + CMake 的时序数据库（`/home/gp7`，提交 `cab15d0`）。
> 硬约束：峰值 RSS ≤ 512 MiB，4 逻辑核；课程负载 = 8 亿初始 + 4 亿追加（12 亿点），10000 序列。
> 本报告为只读代码审查，不修改远端任何文件、不提交 git。所有行号对应本次审查时的源码。
> 已修复的两个瓶颈（MemTable 固定块 256→16 点；Compaction 有界合并 + 32 MiB 输入上限）不重复展开，只在“关联”栏说明与遗留问题的关系。

---

## 0. 结论速览

- 两个 P0 瓶颈已修复，当前无新的 P0（阻塞验收）级缺陷；全量 benchmark 正在运行。
- 最高优先级的结构性债务是 **恢复(reopen) O(总点数)** 与 **查询路径无块缓存/无剪枝**，分别威胁“60 秒恢复”与“100 id × 10 万点查询延迟”两项验收指标（后者是老师建议中明确要测的）。
- 其次是对 CPU 敏感的**写校验热路径 `std::map`** 与**每刷盘一次全量日志轮转**带来的写放大。
- 磁盘编码 RAW（16 B/点）与聚合浮点精度按 `AGENTS.md` 的“最后才优化压缩/缓存”顺序属 P2/P3，不阻塞本轮验收。

---

## 问题清单（按重要性排序）

| 编号 | 问题 | 影响（12 亿估算） | 优先级 | 建议改动规模 |
| --- | --- | --- | --- | --- |
| 1 | 恢复 `Recover()` 全量扫描所有 Segment 逐点重建 `min_timestamp` 与逐序列时间范围 | 40M 点 13s → 12 亿约 6.5~7 分钟；1 亿点约 33s（勉强达标） | **P1** | 中（Manifest v2 格式变更 + 迁移） |
| 2 | 查询路径无块缓存、每 Segment 读全量目录+索引、无 series 级 bloom 剪枝、块统计快速路径仅覆盖单 Segment | 100 id×10 万点扫描 = 10M 点，跨多 Segment 反复 open+pread，无缓存命中 | **P1** | 中（新增 64 MiB 块缓存 + 可选 bloom） |
| 3 | 写校验/提交热路径用 `std::map`（candidate/counts）与 `Shard::series` 全局 `std::map`，且单协调器全局锁串行校验 | perf 中 `ValidateAndReserve` ~18%；20000 点/批 × 10000 序列 O(n log n) | **P1** | 小（`unordered_map`/扁平表 + 缓存 `SeriesBuffer*`） |
| 4 | Segment 数据编码为 RAW（每点 8B 时间戳 + 8B 值 = 16 B，无压缩） | 12 亿 × 16 B ≈ 19.2 GB 段数据；叠加 WAL 与轮转，磁盘/写放大显著 | **P2** | 大（Segment v2 压缩格式，格式变更） |
| 5 | checkpoint 推进 = 每次有效刷盘全量日志轮转（复制 CommitLog + 8 条 Shard WAL 后缀、9 次 fsync、删旧代） | WAL 载荷被写 2 次；每次刷盘额外 9 次 fsync，放大写 I/O | **P2** | 中（改回阈值触发的原地前缀回收） |
| 6 | 刷盘 `FlushImpl` 对整张 MemTable 做二次/三次物化（`groups` map + `WriteSegment` 内部 `Bytes`） | 软刷盘 64 MiB（约 2M 点）时瞬态额外 ~80 MB；硬刷盘更高 | **P2** | 中（按 series/window 流式写，避免整表物化） |
| 7 | 格式天花板：Segment 文件 ≤4 GB、索引 ≤64 MB、Manifest ≤100000 段 / 16 MB、查询元数据 ≤4 MB（与写入 64 MB 不一致） | 当前配置下不可达，但约束未来扩容/加大块 | **P2** | 小（阈值对齐 + 记入格式版本） |
| 8 | 聚合浮点精度：块统计与逐点求和均为朴素 double 累加 | 大窗口 SUM/AVG 有舍入误差累积 | **P3** | 小（Kahan/Neumaier 或整数计数） |
| 9 | `CompactImpl` 在 `highwater` 为空时全量 `ReadSegment` 重建（第二个 O(总点数) 路径） | 与问题 1 同根因，仅在 checkpoint 无 highwater 时触发 | **P3** | 小（随问题 1 一并消除） |

---

## 1.（P1）恢复 `Recover()` O(总点数)：`min_timestamp` 与逐序列范围未序列化

### 问题描述与代码位置
`src/durable.cpp:471-505`，`Engine::DurableState::Recover()` 在打开数据库时：

```text
for(auto& info:segments_) {
  std::map<SeriesId,std::pair<int64,int64>> local_ranges;
  auto segment = internal::ScanSegment(path_, info, [&](const DataPoint& point){ ... });
  info.min_timestamp = segment.value().min_timestamp;          // line 491
  for(const auto& [id,range]:local_ranges) persisted_ranges[id].push_back(range); // line 492
}
for(auto& [id,ranges]:persisted_ranges) memory_.RestoreLast(id, ranges.back().second); // 501
for(const auto& [id,t]:checkpoint_.highwater) memory_.RestoreLast(id, t);            // 505
```

`ScanSegment`（`src/segment.cpp:102-174`）会遍历该 Segment 的**每一个点**并校验整个文件哈希。因此 open 的耗时随磁盘上总点数线性增长。

根因有两处：
1. `SegmentInfo.min_timestamp`（`src/segment.h:11`）注释明确写“Rebuilt from the Segment at open; not serialized in Manifest v1”。Manifest（`src/manifest.cpp:55-60` 的 `TSDBMAN1`）只序列化 `relative_path shard window generation`，不含 `min_timestamp`。
2. 逐序列 max 时间戳其实**已经在 checkpoint 的 `highwater` 里**（`src/manifest.cpp` 的 `TSDBCP4`，`FlushImpl` 里 `next.highwater = memory_.LastTimestamps()`，`durable.cpp:1034`）。`Recover()` 却用一次全量扫描重新算一遍 `persisted_ranges` 再 `RestoreLast`，与第 505 行用 `highwater` 的 `RestoreLast` 重复。

### 当前影响（12 亿估算）
`docs/fix-summary-20261209.md` 记录：40M 点 reopen 约 13s，按线性外推 1 亿点约 33s、12 亿点约 6.5~7 分钟。

- `项目需求.md` 5.3 的“60 秒恢复”明确限定在**1 亿点**规模，当前 33s 尚可过关；但课程实测负载是 12 亿，`mp_write_bench` 的 course 流程里包含“重开恢复 + 正确性检查”步骤，7 分钟重开会极大拖慢最终验收、且一旦评审在 12 亿规模重开就会超时。
- 额外代价：`ScanSegment` 对每个 Segment 做**全文件 FNV-1a 哈希校验**，这一遍本身也是 O(文件字节)，占 reopen 时间的大头。

### 参考成熟实现
- **LevelDB**：Manifest 保存每个 SSTable 的 `smallest/largest key`，恢复只读 Manifest 元数据，不重扫 SSTable；数据校验在真正读到该文件时才做（`Table` 打开时校验 footer）。
- **InfluxDB TSM**：`tsm` 文件头部/footer 有 index，TSI（Series Index）持久化 series→文件→块的映射，重启走索引，不扫数据。
- **Prometheus TSDB**：block 目录里 `meta.json` 持久化 `minTime/maxTime`，`index`（postings）持久化 series 归属，重启读 meta+index，不扫 chunks。
- 共同点：**把“文件级 min/max 时间与逐序列范围”当作元数据持久化，恢复时只读索引，数据校验延后到读取或仅在需要时全量校验。**

### 较优解法（512 MiB / 4 核 / 单机约束）
分两步，第一步即可消除 99% 的扫描开销：

1. **Manifest v2 序列化 `min_timestamp`（格式变更）**：在 `TSDBMAN1` 条目后追加 `min_timestamp` 字段（或在 `WriteSegment` 返回值里已有的 `min_timestamp` 直接写入 Manifest）。`SegmentInfo.min_timestamp` 从此开箱即用，`NeedsAutoCompaction`（`durable.cpp:178`）对 partial window 的过期判断不再依赖重扫。
2. **丢弃 `persisted_ranges` 重建**：直接信任 `checkpoint_.highwater`（`durable.cpp:505` 已存在）做 `RestoreLast`，删除第 471-502 行的 `ScanSegment` 逐点重建。逐序列顺序校验可改为“只对 Manifest 声称的范围做轻量一致性检查”，或完全依赖 WAL 重放时的 `memory_.Validate`（`durable.cpp:539`）来兜底顺序。
3. **保留可选完整性校验**：全文件哈希改为“打开时只读 header+footer 校验，逐块 CRC 在 `ReadBlock` 时校验”（`segment_index.cpp:80-102` 已校验块内 sum/min/max，可再补一个 per-block CRC 到块索引）。这样既不牺牲读路径的正确性，又把 reopen 从 O(总字节) 降到 O(Segment 数)。

改动范围：Manifest 写入/读取 + `Recover()` 逻辑 + 可选块 CRC；涉及 `manifest.cpp`、`durable.cpp`、`segment.cpp`、`segment.h`。

风险与兼容：
- **格式兼容**：Manifest v1 → v2 属格式变更，需保留 v1 读取（向后兼容）或在 v1 上做一次性迁移；不能静默改已有库。`项目需求`/`AGENTS.md` 要求格式变更要有版本号与兼容策略。
- **正确性**：去掉 open 时全文件哈希后，损坏段会被推迟到读取时发现；需要保证 `ReadBlock` 的校验足以覆盖（补块级 CRC 即可）。
- 与已修复两个瓶颈**无关联**（瓶颈 1/2 改动不改 Manifest/Segment 格式）。

---

## 2.（P1）查询路径：无块缓存、全量索引读取、无 series 级剪枝、块统计快速路径不完整

### 问题描述与代码位置
- `src/segment_index.cpp:22-79` `LocateSegmentSeries`：对每个候选 Segment **一次性读出全部 `dir..index` 元数据**（`Read(fd, dir, metadata.data(), size-dir-24)`，line 48），把整个 Series Directory + Block Index 读进内存后，再用 `ids.contains(id)` 过滤。候选 Segment 只按 `window/shard` 过滤（`src/durable.cpp:935-941`），**不做 series 存在性剪枝**，也不做 `min_timestamp` 剪枝。
- `src/segment_index.cpp:80-102` `SegmentFile::ReadBlock`：每次 `::open` + `pread`，**没有任何 LRU/块缓存**。重复查询（`bench/mp_write_bench.cpp` `query_repeats=3`）会反复读相同块。
- `src/query.cpp:154-183` `FullBlockCursor`（块统计快速路径）只在 `MakeAggregateCursor`（`query.cpp:196-198`）判定 `sources.memory.empty() && sources.segments.size()==1` 时启用；**只要一条序列跨多个 Segment 就退回逐点 `BucketCursor`**，块统计失效。
- 课程查询负载是 **Scan**（`mp_write_bench.cpp:321` `db.Scan(ids,start,end)`，100 id × 100000 点 = 10M 点），不经过聚合快速路径。

### 当前影响（12 亿估算）
- 100 id 的查询需要把时间范围内**每个 Segment 的整份目录+块索引**读到内存（单 Segment 元数据上限 `query_source_bytes`=4 MiB，`include/tsdb/config.h:30`）。段数多时，单次查询的元数据读取量 = 相交窗口内 Segment 数 × 索引大小，远超真正需要的 100 条序列的索引。
- 10M 点跨大量块，`ReadBlock` 逐块 open+pread 无缓存；`query_repeats=3` 时约 2/3 的块是重复读。老师建议明确要测“100 id、10 万点范围查询延迟”，这是直接影响分数的项。
- 混合负载（4 写 16 查）下，无缓存的重复盘读还会与写路径抢 SSD 带宽，放大写长尾。

### 参考成熟实现
- **InfluxDB TSM**：`tsi` 索引 + WAL/Cache；块缓存（`tsm1` 的 block cache）对热点块做 LRU。
- **Prometheus TSDB**：block 的 `index`（postings）在内存中做 series 级剪枝；查询只对命中的 series 读 chunks。
- **LevelDB**：`TableCache` 缓存打开的 SSTable 与 Block，`FilterBlock`（Bloom filter）在数据块之上做存在性快速否决。
- 三者都把“查询定位”和“数据块读取”分层，并用 bloom/postings 在磁盘读之前剪掉无关文件/块。

### 较优解法（512 MiB / 4 核约束）
按收益/风险从小到大：

1. **块缓存（低风险，收益大）**：实现 `AGENTS.md` 已预算的 **64 MiB 块缓存**。以 `(segment path, block offset)` 为键缓存 `ReadBlock` 结果，LRU 淘汰，容量由 `ResourceManager` 统一统计（不要散落魔法常量）。读路径不动其它逻辑，只把 `SegmentFile::ReadBlock` 的 open+pread 换为“查缓存 → 未命中再读”。RSS 可控在预算内。
2. **series 存在性剪枝（中风险）**：在 Segment header（或 Manifest 条目）加一个**每 Segment 的 Bloom filter / 紧凑 series 位图**，`Capture` 阶段在 `LocateSegmentSeries` 之前先否决不含目标 series 的 Segment，避免读整份索引。或者更轻量：先只 `pread` Series Directory（跳过 Block Index），Directory 不命中就跳过该文件。
3. **`min_timestamp`/`max_timestamp` 剪枝**：问题 1 落地后，`Capture` 可用 `info.min_timestamp` 对 `end` 做否决（当前只用了 `window`，未用 `min_timestamp`），进一步缩小候选。
4. **多 Segment 块统计快速路径**：让 `Aggregate` 在“memory 为空、且所有 Segment 块的桶边界都完整覆盖”时也走 `FullBlockCursor`（逐 Segment 累加块统计），而非要求 `segments.size()==1`。收益仅对聚合查询；课程 Scan 不受影响。

改动范围：`segment_index.{h,cpp}`（缓存 + 剪枝）、`segment.{h,cpp}`/`manifest.cpp`（bloom/位图，若选 2）、`query.cpp`（快速路径放宽）、`config.h`（缓存预算）。

风险与兼容：
- 块缓存与 bloom 是**读路径增强**，不改磁盘格式即可落地（bloom 若放 header 则是格式变更，需 v2）。
- 与已修复瓶颈**无关联**；不影响写入正确性，需用“查询期间并发写/过期/合并”用例回归读视图一致性。

---

## 3.（P1）写校验/提交热路径 `std::map` 与单协调器串行

### 问题描述与代码位置
- `src/phase02_internal.cpp:69-113` `ValidateAndReserve`：`std::map<SeriesId,int64> candidate`（line 73）+ `std::map<SeriesId,size_t> counts`（line 74），每个点做 `map` 查找/插入，O(n log n) 且大量节点堆分配。
- `src/phase02_internal.h:62`：`struct Shard { std::map<SeriesId, SeriesBuffer> series; }`——`Find(id)`（`phase02_internal.cpp:17-24`）是 O(log n) 树查找，`Append`/`ApplyPrepared`/`ReleaseReservations` 每点都要 `Find` 一次（`ApplyPrepared` 在 `durable.cpp:789` 被每点调用）。
- 结构性背景：`ValidateAndReserve` 全程持有 `CommitCoordinator::mutex_`（全局唯一），按 `AGENTS.md` 的“正确性优先、协调器串行安排校验与提交”设计，4 个写进程 → 1 个 Engine → 单协调器，校验是串行点。perf 火焰图（`docs/fix-plan-20261209-memtable-block.md`）记录 `ValidateAndReserve` 约 18% 热点。

### 当前影响（12 亿估算）
课程负载每批 20000 点覆盖 10000 序列，每批做 ~20000 次 `map` 插入 + 多次树查找；20000 点 × 13 层树深 × 缓存未命中，是纯 CPU 浪费。在 4 核配额下，这一项直接压低“8 亿点最快导入/每秒最多写多少条”的分数（老师建议明确要测）。

### 参考成熟实现
- **InfluxDB TSM / Prometheus Head**：按 series 分片后用**哈希表**（`map[seriesID]cache` / series hash map）而非平衡树；批内候选用扁平 `unordered_map` 或“先路由后按分片局部校验”。
- **LevelDB**：内存 `skiplist` 其实也是平衡树，但写入路径不按“每点全局查找”设计；对应到本项目，正确的对照是“把 per-series 状态放进哈希表，批次内只做一次路由”。

### 较优解法（512 MiB / 4 核约束）
1. **`candidate`/`counts` 换 `std::unordered_map`**（或按 series_id 排序后的扁平 `vector` + 二分，避免哈希节点分配）：单批 20000 点 O(n) 期望；`std::hash<uint64_t>` 在 libstdc++ 上是恒等函数，跨平台确定，无随机种子问题。
2. **`Shard::series` 换 `std::unordered_map`**，并让 `ValidateAndReserve`/`ApplyPrepared` 在批内**缓存 `SeriesBuffer*`**（先 `reserve` 定位一次，循环内复用指针），把每点 1~2 次树查找降为 1 次哈希查找。
3. 保持校验**语义不变**：`candidate` 的迭代顺序不参与正确性（只用于最终 reservation 赋值），换成哈希表不影响“批次内逐点、穿插序列仍严格递增”的判定。
4. 结构上暂**不**并行化校验（`AGENTS.md` 要求先证明协调器是瓶颈，且只允许按不相交分片/序列并行）；若后续确认，可按 `ShardForSeries` 把批次拆到分片局部表再合并。

改动范围：仅 `phase02_internal.{h,cpp}` 与少量调用点。

风险与兼容：
- 低风险；不改磁盘格式、不改提交协议、不改时间戳/过期校验语义。
- 与已修复瓶颈**弱关联**：瓶颈 1 把块粒度 256→16 后 `ValidateAndReserve` 的 `projected` 计算更快，但 `std::map` 热点仍在，本项是它的自然后续。
- 需回归：严格递增/穿插乱序/过期拒绝/并发同序列提交顺序用例（不变式不变）。

---

## 4.（P2）Segment 数据 RAW 编码（16 B/点，无压缩）

### 问题描述与代码位置
`src/segment.cpp:41-100` `WriteSegment`：每个点固定写 `Add(timestamp,8) + Add(value,8)` = 16 B（line 80-89），块大小固定 256 点（`while(j<points.size() && j-i<256)`，line 75），块索引存 `first/last/sum/min/max` 但数据体是裸的。`DataPoint` 本身 24 B（`include/tsdb/types.h:12-15`），WAL 里 PREPARE 也是 24 B/点（`EncodePrepare`，`durable.cpp:262-268`）。

### 当前影响（12 亿估算）
- 段数据：12 亿 × 16 B ≈ **19.2 GB**；WAL PREPARE 另 24 B/点，叠加问题 5 的轮转复制与 compaction 重写，磁盘占用与写放大显著（基线 6.8 亿点时 `write_bytes` 已是原始载荷 4.2×）。
- 无压缩意味着 1 亿点 60 分钟内导入时，盘写字节数接近硬上限的量级，压缩能直接降 I/O 长尾（基线停顿点 `jbd2_log_wait_commit`/`folio_wait_bit`）。

### 参考成熟实现
- **Gorilla / Facebook**：时间戳用“首值全量 + 后续差值（delta-of-delta）变长编码”，数值用“首值全量 + 后续 XOR 变化位”编码。
- **InfluxDB TSM**：每块内时间戳 delta 变长 + 数值 XOR；**Prometheus chunk**：varbit + XOR（`xorAppender`）。两者都是“块内压缩、接口不变”。
- 共同点：压缩以**块**为单位、编码器可替换、不侵入查询/快照/Manifest 逻辑（对应本项目 `AGENTS.md` 的“编码以块为单位并可替换”）。

### 较优解法（512 MiB / 4 核约束）
在 `WriteSegment`/`ScanSegment`/`ReadBlock` 之间插入**可替换的块编码器接口**：先实现正确可校验的“时间戳 delta 变长 + 数值 XOR”块编码（Gorilla 风格），块索引仍存 `first/last/sum/min/max`（这些统计由编码前的原始值算出，保持不变），`ReadBlock` 解码后按现有校验（块内严格递增、sum/min/max 一致）核对。压缩/解压纯 CPU、无额外大缓冲，RSS 影响可忽略。

改动范围：`segment.{h,cpp}` 的读写两侧 + 块编码器；`segment_index.cpp` 的 `ReadBlock` 解码。

风险与兼容：
- **格式变更**（Segment v2）：需格式版本号 + 迁移/兼容策略；`AGENTS.md` 明确“推荐先实现正确可校验版本，再在同一接口下加入压缩”。
- 按 `AGENTS.md` 性能定位顺序，压缩是**最后**才做的优化，本轮验收前不必上，列为 P2 后备。
- 与已修复瓶颈**无关联**（瓶颈 2 的 compaction 只改合并策略，输出仍走 `WriteSegment`，压缩后自动受益）。

---

## 5.（P2）checkpoint 推进 = 每次有效刷盘全量日志轮转（写放大 + 9 次 fsync）

### 问题描述与代码位置
`src/durable.cpp:1075` `FlushImpl` 每次写完 Segment 都调用 `RotateCheckpointLogs`（line 1093-1133）：把 CommitLog 后缀（`commit_offset`→EOF）与 8 条 Shard WAL 后缀（`shard_offsets[shard]`→EOF）`CopySuffixDurably` 到 `generation+1` 的新文件，fsync 9 个文件后发布 checkpoint、删旧代。`config.h` 里的 `log_reclaim_min_bytes` 已标注“Deprecated compatibility option; log generations now rotate at every effective Flush”，说明原地前缀回收被“每次刷盘轮转”取代。

### 当前影响（12 亿估算）
- 每次刷盘把“自上次 checkpoint 以来的 WAL 载荷”再复制一遍：WAL 数据实际上被写 **2 次**（PREPARE 一次 + 轮转复制一次），加上 Segment 16 B/点，是基线写放大 4.2× 的重要成分。
- 每次有效刷盘额外 **9 次 fsync + 9 次目录 sync**；刷盘越频繁（软阈值 64 MiB 触发），fsync 与复制越密集，放大 SSD 长尾。

### 参考成熟实现
- **LevelDB**：WAL 达到阈值才切换新 log，旧 log 由 MemTable 刷盘后可整体删除/复用；Manifest 是文件集合的权威，不靠“每刷盘轮转”。
- **InfluxDB TSM**：WAL 段按大小滚动，Cache 刷成 TSM 后旧 WAL 段删除。
- **Prometheus TSDB**：Head WAL 按段滚动，compact 后 checkpoint 只推进“安全偏移”，WAL 前缀按需截断/删除。
- 共同点：**checkpoint 只推进偏移，日志滚动/回收按大小或阈值触发，不与每次刷盘强绑定。**

### 较优解法（512 MiB / 4 核约束）
恢复“阈值触发的原地前缀回收”：checkpoint 推进 `commit_offset`/`shard_offsets` 即可，**不轮转 generation**；当某条 WAL 的可回收前缀超过 `log_reclaim_min_bytes`（或段数阈值）时，才做一次前缀回收（`fallocate PUNCH_HOLE` 打洞，或一次性拷贝后缀到新段）。把 `log_reclaim_min_bytes` 从“弃用”恢复为有效阈值并进入 benchmark 报告。

改动范围：`RotateCheckpointLogs`/`CleanupObsoleteLogs`/`FlushImpl` 与 `Checkpoint` 序列化语义（`log_generation` 可能退化为可选字段）。

风险与兼容：
- 涉及崩溃恢复不变量（checkpoint 之后的数据必须仍可重放），改动风险高于纯读路径，需完整故障注入回归（覆盖“部分 PREPARE 后/COMMIT 前后/回收前后”）。
- 与已修复瓶颈 2**相关**：compaction 有界化已降低刷盘后的重写，但每次刷盘轮转仍叠加写放大，本项与瓶颈 2 互补。
- 格式兼容：checkpoint 已有多版本（`TSDBCP1..4`），可加 `TSDBCP5` 或复用 `log_generation` 语义，需版本号。

---

## 6.（P2）刷盘 `FlushImpl` 对整张 MemTable 二次/三次物化（RSS 瞬态峰值）

### 问题描述与代码位置
`src/durable.cpp:1018-1091` `FlushImpl`：`memory_.CaptureAll()` 取块引用后，line 1046-1060 把**全部点**拷入 `std::map<pair<shard,window>, vector<DataPoint>> groups`（24 B/点），随后逐 group 调 `WriteSegment`，`WriteSegment` 内部又 `sort` + 构造 `Bytes b`（16 B/点）。`CaptureAll` 本身（`phase02_internal.cpp:214-224`）只共享块指针不拷点，但 `groups` 与 `Bytes` 是两次全量物化。

### 当前影响（12 亿估算）
MemTable 块本身约 32 B/点（`StoredPoint`=DataPoint24+CommitVersion8），软刷盘 64 MiB ≈ 2M 点时，`groups`（24 B/点）≈ 48 MB + 单 group `Bytes`（16 B/点）≈ 8 MB 叠加，瞬态额外 ~56 MB；硬刷盘 128 MiB（约 4M 点）时翻倍。在 512 MiB RSS 硬限下，这是除 MemTable 之外最大的刷盘 RSS 尖峰来源。

### 参考成熟实现
- **InfluxDB TSM**：Cache 按 series 分块，`Snapshot()` 按 series 顺序落盘，不先构造“全库分窗大 map”。
- **Prometheus Head**：按 series 逐个 chunk 编码写入，工作集只保留单个 chunk。
- 共同点：**按 series/window 流式编码写出，避免“整表分组 map + 整段字节缓冲”双物化。**

### 较优解法（512 MiB / 4 核约束）
改 `FlushImpl`：从 `CaptureAll` 得到的 `SeriesView` 直接按 `(shard, window)` **流式**聚合并增量写 Segment（或先只对单个 series 排序落块，复用一个小缓冲），去掉 `groups` 这张“全库分组 map”；`WriteSegment` 内部避免同时持有 `points` 与 `Bytes b`（可用“写指针 + 分块 flush 到 fd”减少峰值）。

改动范围：`FlushImpl` 与 `WriteSegment` 接口（可能改为“接收迭代器/回调”）。

风险与兼容：
- 不改磁盘格式、不改提交/可见性协议，风险中低；需回归刷盘期间并发写的一致性（MemTable 快照语义）。
- 与已修复瓶颈 1**相关**：瓶颈 1 把块 256→16 后稀疏序列的段变小、刷盘更频繁，本项降低每次刷盘的 RSS 尖峰，与瓶颈 1 的收益叠加。
- 不改 MemTable 快照不变量：`CaptureAll` 的块引用在“捕获后只追加、快照 size 边界只读”前提下已正确，本项仅改写出方式。

---

## 7.（P2）格式天花板：Segment ≤4 GB、索引 ≤64 MB、Manifest ≤100000 段/16 MB、查询元数据 ≤4 MB

### 问题描述与代码位置
- `src/segment.cpp:107` `ScanSegment`：`size>UINT32_MAX` 判损坏，即单 Segment ≤4 GB。
- `src/segment.cpp:134-135`：`kMaxIndexBytes=64 MB`，`size-dir-24 > 64 MB` 即拒绝扫描。
- `src/manifest.cpp:16` `kMaxMetadataBytes=16 MB`；`PublishManifest`（line 55-57）与 `ReadManifest`（line 47）限定 `segments.size()>100000`。
- `src/segment_index.cpp:42` `LocateSegmentSeries`：`size-dir-24 > metadata_limit` 拒绝，而查询调用传入 `config_.query_source_bytes`（默认 4 MB，`config.h:30`）——**写侧允许 64 MB 索引，读侧只允许 4 MB**，阈值不一致。

### 当前影响（12 亿估算）
当前配置下（块 256 点、软刷盘 64 MiB ≈ 2M 点/段，段索引 ~500 KB）均远低于这些上限，**不会命中**。但它们是隐性约束：一旦将来加大块、合并出更大段或压缩（问题 4）改变每点字节数，就会先撞到 4 MB 查询元数据上限（约 16.7M 点/段）或 4 GB 文件上限（约 256M 点/段），使“能写不能查”。

### 参考成熟实现
- **LevelDB/InfluxDB TSM/Prometheus**：对单文件/单块大小设上限，但**读写两侧一致**，且把上限写进格式版本，扩容时升版本 + 迁移，而非写读阈值分离。

### 较优解法（512 MiB / 4 核约束）
1. 对齐读写阈值：把 `query_source_bytes` 的语义与 `kMaxIndexBytes` 解耦，或用同一常量；至少在 `ValidateConfig` 里对“单段可写最大索引 > 查询可读最大索引”给出明确告警或统一到 64 MB。
2. 把 `UINT32_MAX`/64 MB/100000 段/16 MB 等天花板收进**格式版本常量**并写进文档，避免散落魔法数字。

改动范围：`config.{h,cpp}`、`segment.cpp`、`segment_index.cpp`、`manifest.cpp` 的阈值与校验。

风险与兼容：低风险（仅阈值/校验）；不触碰格式，除非未来真正扩容时升 v2。

---

## 8.（P3）聚合浮点精度：朴素 double 累加

### 问题描述与代码位置
- `src/segment.cpp:88-92` 块统计 `index.sum += points[k].value`（朴素累加）。
- `src/query.cpp:117-124` `BucketCursor` 逐点 `a.sum += point->value`；`query.cpp:158-166` `FullBlockCursor` `sum += b.sum`（块和再累加）。
- AVG/SUM 对长窗口（10 万点/更大）做串行 double 相加，存在舍入误差累积；块和再求和会放大误差（分层求和不是成对/补偿求和）。

### 当前影响
对课程“100 id × 10 万点”的 Scan 无影响；仅对 SUM/AVG 大窗口聚合有精度影响。若评测关注聚合数值精度，会在长窗口/大数值上出现与逐点精确求和的可观测偏差。

### 参考成熟实现
- **Prometheus**：对 float 采用与 IEEE-754 兼容的求和（有已知误差说明），counter 用整数累计；对高精度场景建议成对（pairwise）或 Kahan 补偿求和。
- **InfluxDB**：块统计用 double，同样存在精度说明；工程上更常用**Kahan/Neumaier 补偿求和**或**成对求和**以显著降误差。

### 较优解法（512 MiB / 4 核约束）
块统计与聚合累加改为 **Kahan（或 Neumaier）补偿求和**，代价是每点多 1~2 次浮点运算（可忽略）；COUNT 保持 `uint64_t` 不变。不改磁盘格式（块索引里的 sum 仍存 double，只是计算更精确）。

风险与兼容：极低；仅浮点累加方式变化，需回归聚合数值用例。与已修复瓶颈无关。

---

## 9.（P3）`CompactImpl` 在 `highwater` 为空时全量 `ReadSegment` 重建

### 问题描述与代码位置
`src/durable.cpp:1240-1247` `CompactImpl`：`if(next.highwater.empty())` 时对 `current` 里**每个 Segment 调 `ReadSegment`**（逐点读入）重建每序列 max 时间戳，是第二个 O(总点数) 路径。正常流程里 `highwater` 来自 `FlushImpl` 的 `LastTimestamps`（line 1034），一般非空；但在“checkpoint 无 highwater”的历史/迁移库上会触发全量读。

### 当前影响
正常情况下不触发；一旦触发（如兼容旧 checkpoint 的库），一次 compaction 会额外全量读全库，与问题 1 同根因、同量级风险。

### 参考成熟实现 / 解法
与问题 1 相同：把“逐序列 max 时间戳”与“文件 min/max 时间”作为元数据持久化（checkpoint.highwater 已有前者、Manifest v2 补后者），彻底消除“为空时全量重建”分支。改动并入问题 1，单独列为 P3 提醒。

风险与兼容：随问题 1 一并处理；不改则保持现状（正确但慢）。

---

## 附：已确认“无需修复”的观察点（避免误报）

- **MemTable 刷盘快照并发安全**：`FlushImpl` 在 `DurableState::mutex_` 下 `CaptureAll`，随后按 `SeriesView.size` 边界读块；写入路径 `ApplyPrepared` 只在 `size` 之后追加且同样持有锁，快照所读区间与追加区间不重叠，无数据竞争、无重复可见。不列为问题。
- **查询 I/O 不加全局锁**：`Capture` 收集候选 SegmentInfo 在锁内（元数据级），`LocateSegmentSeries`/`ReadBlock` 的盘 I/O 在锁外，符合“长查询不阻塞写”。已正确。
- **过期/回收顺序**：`Manifest 发布 → Checkpoint 持久化 → 删旧 WAL/Segment` 的顺序与 `pins_`/`active_captures_` 引用计数符合 `AGENTS.md` 的文件生命周期要求。未发现顺序反转。
