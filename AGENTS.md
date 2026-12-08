# Project 2 时序数据库实现指南

## 目标与适用范围

本仓库实现一个单机、磁盘持久化、支持多线程并发访问的时序数据库。所有实现决策必须优先满足 `项目需求.md`，并同时服务以下目标：

- 至少 1 亿个有效数据点、1 万条时间序列。
- 4 个逻辑 CPU 核、进程峰值 RSS 不超过 512 MiB。
- 同步持久化条件下，1 亿点导入在 60 分钟内完成，且包含最终刷盘和导入产生的合并。
- 支持 4 个写入线程、16 个查询线程及后台刷盘、合并、过期回收并发运行。
- 异常退出后 60 秒内恢复服务；故障注入覆盖写入、刷盘、文件发布、合并和回收。

默认使用 C++20 与 CMake；如果仓库后续已经形成其他工具链，以已有工具链为准，不要为了统一风格重写无关代码。

## 架构主线

实现必须保持下面的主线，不要把系统退化成一个全局锁保护的内存表，也不要为每个请求临时创建线程。

```text
Put / WriteBatch
        |
        v
全批校验与批量路由  hash64(series_id) % shard_count
        |
        +----> Shard 0 PREPARE -> Shard 0 WAL --+
        +----> Shard 1 PREPARE -> Shard 1 WAL --+---- 各分片批量持久化，暂不可见
        +----> ...                           |
        +----> Shard N-1 PREPARE -> WAL ------+
        |
        v
Commit Log 记录全局 COMMIT 决定
        |
        v
各 Shard 追加 MemTable / 统一发布 CommitVersion
        |
        v
后台按 shard + time window 刷成不可变 Segment
        |
        v
Manifest 发布文件集合 / Checkpoint 推进 / 安全回收 WAL
```

核心原则：序列分片负责写入并行，时间窗口负责磁盘组织；Shard WAL 保存各分片的数据载荷，Commit Log 和统一提交版本负责跨分片原子性与查询可见性。

## 架构参考与边界

本设计吸收成熟时序数据库中已经验证的模式，但不照搬其全部功能：

- 参考 InfluxDB TSM 的 `WAL -> Cache -> TSM files -> Compaction` 路径、按序列组织时间有序数据、文件原子安装和缓存上限背压。
- 参考 Prometheus TSDB 的 `Head -> WAL -> immutable time blocks -> compaction` 路径，将近期可变数据与历史不可变时间块分离。
- 参考 LevelDB 的预写日志、MemTable、Manifest、版本化读取和不可变文件思想，但不采用全库 Level 0 到 Level N 的通用键范围合并。

对应关系如下：

```text
成熟系统概念                 本项目概念
InfluxDB Cache / Prometheus Head -> Shard MemTable
InfluxDB TSM / Prometheus Block  -> TSM-style Segment
FileStore / Block directory      -> Manifest + SegmentStore
Compaction Planner               -> shard + time-window CompactionPlanner
WAL segment                      -> per-shard WAL segment
```

本项目不实现标签索引、网络服务、分布式副本、乱序写缓冲或任意历史点更新。输入中的乱序点必须明确报错，不能静默排序、覆盖或延迟修复。

## 组件职责

以下名称描述职责边界，不强制对应同名 C++ 类，但实现中不得把职责重新混成一把全局锁：

- `Engine`：实现 Put、WriteBatch、Scan、Aggregate、ExpireBefore 和关闭流程；不直接编码磁盘文件。
- `CommitCoordinator`：给所有写入和过期操作确定全局顺序，分配 `batch_id` 与候选 CommitVersion，驱动 VALIDATE/PREPARE/COMMIT/APPLY/PUBLISH。
- `Shard`：拥有序列时间戳状态、active/immutable MemTable、Shard WAL 和本分片的任务队列。
- `ShardWAL`：持久化本分片的 PREPARE 数据载荷；PREPARE 本身不代表事务已提交。
- `CommitLog`：持久化跨分片事务的唯一 COMMIT 决定以及 ExpireBefore 记录，是恢复提交状态的权威。
- `SegmentStore`：读取、校验和发布不可变 Segment；通过 Manifest 提供只读文件集合。
- `SnapshotRegistry`：固定查询版本、过期边界、MemTable 与 Segment 引用，并在 Cursor 关闭后释放。
- `CompactionPlanner`：只在同一 shard + time window 内选择合并任务，不直接改变可见文件集合。
- `ResourceManager`：统一统计内存、CPU token、后台队列和背压状态。

前台写入路径不得同步执行 Segment 压缩或合并；后台任务不得绕过 Manifest 直接使新文件对查询可见。

## 分片规则

### 逻辑分片与工作线程

- 默认 `shard_count = 8`，必须可配置并在创建数据库时写入元数据；打开已有数据库时不得静默改变。
- 分片数是逻辑并发单元，不等于线程数。使用最多 4 个共享工作线程处理 8 个分片，不为每个分片常驻一个 CPU 工作线程。
- 路由使用稳定的 64 位哈希：`shard_id = hash64(series_id) % shard_count`。不得使用进程启动时随机种子的哈希，否则重启后数据会路由到不同分片。
- 同一 `series_id` 永远进入同一分片，便于维护严格递增的时间戳并避免跨分片合并同一序列。
- 单条热点序列天然只能在一个分片内有序追加。不要宣称分片能够消除单序列竞争；应通过批量合并、短临界区和追加式结构降低竞争。

### 分片示例

讲解时可用 4 个分片和 `series_id % 4` 简化演示；实现仍使用稳定哈希。假设收到：

```text
(1001, 10:00:01.000, 21.4)
(1005, 10:00:02.000, 21.6)
(1002, 10:00:01.000, 57.0)
(1007, 10:00:03.000, 1500.0)
```

简化路由结果：

```text
Shard 1: series 1001, 1005
Shard 2: series 1002
Shard 3: series 1007
Shard 0: 本批次无数据
```

内存中每个分片独立维护追加式 MemTable。Shard 1 的 MemTable 包含两个序列缓冲，但每个序列内部仍按时间递增。刷盘后，10:00 到 11:00 的数据进入 `shard-01/window-10/`；11:00 之后的新数据仍属于 Shard 1，但进入下一个时间窗口。

## 内存组织

每个分片维护：

- 一个 active MemTable，接收新写入。
- 零个或少量 immutable MemTable，等待后台刷盘。
- `committed_last_timestamp`，记录每条序列最近已提交的时间戳。
- `reserved_last_timestamp`，记录排队中已通过校验但尚未发布的写入上界。
- 当前分片的 Segment 元数据只读视图。

MemTable 必须针对追加写优化：

- 先将 WriteBatch 按分片、再按序列分组，一次路由后批量追加。
- 每条序列使用分块追加缓冲，不要对每个数据点使用独立堆对象，也不要在平衡树中逐点插入。
- 写入只追加新数据，不原地修改历史数据。
- active MemTable 达到分片阈值或全局内存水位后冻结为 immutable；冻结应是短操作，编码和磁盘写入在后台完成。
- immutable 队列达到上限时对前台施加背压，不允许无界增长。

### 写入校验的强制语义

所有校验必须发生在任何 WAL PREPARE、MemTable 修改和可见性发布之前。失败批次不得留下可见数据、时间戳状态变化或可恢复的 COMMIT 记录。

对一个 WriteBatch，按调用者给出的点顺序扫描；对每个 `series_id` 维护批次内候选时间戳。不得先排序后把非法输入变成合法输入。

```text
base = max(committed_last_timestamp, reserved_last_timestamp)
for point in input order:
    if point.timestamp < expire_cutoff: reject whole batch
    if point.timestamp <= candidate_last[series_id]: reject whole batch
    candidate_last[series_id] = point.timestamp
```

- 第一条点与 `base` 比较，后续点与同批次该序列的前一条点比较。
- 相同时间戳属于未严格递增，必须拒绝。
- 批次内同一序列即使被其他序列穿插，也必须保持出现顺序严格递增。
- 错误必须区分 `TimestampNotIncreasing`、`BelowExpireCutoff`、参数错误和持久化错误。
- 批次校验成功后才建立时间戳 reservation；提交时把 reservation 转为 committed，失败或 ABORT 时释放。
- 同一分片内影响相同序列的操作按提交队列顺序校验，避免两个并发批次都基于同一个旧时间戳通过。

正确性优先版本可以由 CommitCoordinator 串行安排 mutation 的校验和提交；完成 benchmark 后，只有确认协调器是瓶颈，才允许并行处理不相交分片或不相交序列，且不得改变上述语义。

## 写入提交与分片 WAL

按最新评审结论，WAL 可以按 Shard 分批次提交。本项目采用“分片 WAL 保存数据 + 单一 Commit Log 保存提交决定”的单机原子提交协议。它不是分布式共识；Commit Log 只保存小型提交元数据，数据载荷仍并行写入各 Shard WAL。

### 记录类型

```text
Shard WAL: PREPARE(batch_id, commit_version, shard_id, points, checksum)
Commit Log: COMMIT(batch_id, commit_version, shard_bitmap, checksum)
Commit Log: EXPIRE(commit_version, cutoff, checksum)
可选记录:  ABORT(batch_id, reason)
```

`Put` 按只有一个点的 WriteBatch 处理。一个 WriteBatch 只有一个 `batch_id` 和一个 `CommitVersion`，无论涉及多少分片。

`batch_id` 必须全局唯一。候选 CommitVersion 在完整校验后分配；如果后续持久化失败，可以留下版本空洞，但该版本不得发布、返回或复用。

### 提交状态机

1. `VALIDATE`：完整检查批次参数、过期边界和所有序列时间戳；任何错误立即结束，整批不写 WAL、不改 MemTable。
2. `RESERVE`：按 shard_id 升序锁定相关分片的短临界区，建立序列时间戳 reservation，避免并发校验竞态。
3. `PREPARE`：将子批次写入各相关 Shard WAL；同一 Shard 内可将多个事务 Group Commit。所有相关 PREPARE 必须完成持久化。
4. `DECIDE`：所有 PREPARE 成功后，在 Commit Log 追加唯一 COMMIT 决定并同步。COMMIT 记录是事务是否已提交的恢复权威。
5. `APPLY`：把各子批次追加到对应 MemTable，数据携带同一个 CommitVersion；完成前对查询不可见。
6. `PUBLISH`：所有相关分片 APPLY 完成后，按版本顺序推进 `published_commit_version`，再向调用者返回成功。
7. `ABORT`：任一 PREPARE 失败且 COMMIT 尚未写入时，释放 reservation；已写入的孤儿 PREPARE 在恢复和 WAL 清理时忽略。

RESERVE 阶段还必须预留 APPLY 所需的 MemTable 容量，使 COMMIT 持久化后的 APPLY 在正常情况下不再因内存分配失败。APPLY 必须按 `batch_id` 幂等；同一批次重试或恢复时不能重复插入。

### 崩溃语义

- 崩溃发生在 COMMIT 之前：即使某些 Shard WAL 已有 PREPARE，恢复也必须整批忽略。
- 崩溃发生在 COMMIT 之后、APPLY 之前或过程中：恢复必须根据 COMMIT 和所有 PREPARE 把整个批次重新应用到全部相关分片。
- COMMIT 存在但缺少某个声明分片的完整 PREPARE，属于持久化损坏，必须报错，不能部分恢复。
- WAL 尾部不完整或校验失败的 PREPARE 不得重放。
- 提交版本必须按顺序发布，后一个版本不能越过尚未决定的前一个版本。
- COMMIT 已持久化后发生意外 APPLY 错误时，事务不能再 ABORT；引擎必须停止接受新写入并完成恢复或进入明确的 fatal 状态，不能把已提交数据当作普通失败丢弃。

### ExpireBefore 的提交顺序

ExpireBefore 与 WriteBatch 进入同一个 CommitCoordinator 顺序，但不写 Shard WAL：

1. `cutoff < current_cutoff` 返回 `CutoffRegression`。
2. `cutoff == current_cutoff` 幂等成功，返回当前过期边界对应的 CommitVersion，不生成新状态。
3. `cutoff > current_cutoff` 时，在 Commit Log 写入并同步 EXPIRE，再发布新的 cutoff 和 CommitVersion。
4. 排在 EXPIRE 之后的写入必须使用新 cutoff 校验；排在它之前且已经提交的旧数据可以随后变为不可见。

CommitCoordinator 必须保证写入校验使用的 cutoff 与该写入的全局提交顺序一致，不能先按旧 cutoff 通过校验、最后却发布在更高 cutoff 的 EXPIRE 之后。

### 性能约束与代价

- Shard WAL 将大块数据载荷分散到不同追加流，降低单个 WAL 写锁和编码路径的竞争。
- Commit Log 仍是全局串行点，但记录很小；必须通过批量追加和 Group Commit 摊薄同步开销。
- 单块 SSD 上多个 WAL 不等于获得多块磁盘的并行带宽，主要收益来自 CPU 编码、锁竞争和批量队列解耦。
- 相比统一 WAL，该协议增加一次提交决定和孤儿 PREPARE 清理复杂度；未经基准数据不得继续增加更多提交阶段。

## 磁盘分片与时间窗口

磁盘文件先按分片隔离，再按时间窗口组织：

```text
db/
  META
  MANIFEST
  COMMITLOG/
    commit-<number>.log
  shard-00/
    WAL/
      wal-<number>.log
    window-<start>-<end>/
      segment-<generation>-<id>.tsm
  shard-01/
    WAL/
      wal-<number>.log
    window-<start>-<end>/
      segment-<generation>-<id>.tsm
  ...
```

- 时间窗口大小必须可配置，默认可使用 1 小时；窗口编号由时间戳确定。
- 当前时间窗口允许持续产生新的 Segment，不允许原地修改已有 Segment。
- 合并只在同一分片、同一时间窗口内进行，避免全库重写和无关分片竞争。
- 热窗口以写入优先，只进行必要的小文件控制；窗口关闭后再做更充分的合并。
- 完全早于过期边界、且不再被任何快照引用的窗口，可以整窗口删除。
- 过期边界落在窗口内部时，不要立即随机删除；在该窗口后续合并时过滤过期点。
- `META` 固化格式版本、稳定哈希算法、shard_count 和 window_size；已有数据库打开时不得静默改变。

## TSM 风格 Segment

Segment 一旦发布即不可变。实现至少包含以下逻辑区域，物理排列可在保证可恢复和可校验的前提下调整：

```text
Header
Series Directory
Compressed Data Blocks
Block Index
Footer
```

- Header：格式版本、分片、时间窗口、文件时间范围、生成代次。
- Series Directory：文件包含的 `series_id`，以及该序列对应的 Block Index 范围。
- Data Block：只包含一条序列的一段连续时间数据，块内时间戳严格递增。
- Block Index：文件偏移、压缩后长度、点数、最小和最大时间。
- Footer：目录和索引位置、文件完整性校验信息。

每个块保存 `count`、`sum`、`min_value`、`max_value` 和时间范围。聚合窗口完整覆盖数据块时可直接使用块统计；只覆盖边界时才解压逐点计算。

编码应以块为单位并可替换。推荐先实现正确且可校验的版本，再在同一接口下加入时间戳差分变长编码和数值 XOR 编码。不得让压缩算法侵入查询、快照或 Manifest 逻辑。

## 查询与聚合

Scan 和 Aggregate 共用读取路径：

1. 在接口调用时固定 `published_commit_version`、`expire_cutoff`、Manifest 文件集合和需要引用的 MemTable。
2. 根据 `series_id` 只访问相关分片，根据 `[start, end)` 只访问相交时间窗口。
3. 通过 Series Directory 和 Block Index 定位相关数据块。
4. 为内存表和 Segment 创建有界迭代器。
5. 使用小顶堆按 `(timestamp, series_id)` 流式多路归并，Cursor 不得缓存全部结果。

Aggregate 对每条序列独立分桶，窗口从用户的 `start` 开始。完整覆盖的数据块可以使用块统计；边界块解压后逐点计算。`AVG = SUM / COUNT`，空窗口不输出。

Cursor 结束或 `Close()` 后必须释放 MemTable 和 Segment 引用。长查询不得持有全局写锁。

## 快照、过期与文件生命周期

- `ExpireBefore` 与写入一起进入全局版本顺序，边界只能前进，相同 cutoff 幂等。
- 逻辑过期先发生：新查询过滤 `timestamp < cutoff`，新写入也必须拒绝低于 cutoff 的点。
- 物理回收后发生：旧查询继续使用创建时的 cutoff 和文件集合。
- Manifest 发布新文件集合后，旧文件进入 retired 状态；只有引用计数为零或等价的安全条件满足后才删除。
- 文件发布顺序必须是“新文件写完并同步 -> 原子发布 Manifest -> 标记旧文件待回收”。不得先删除旧文件。

## Manifest、Checkpoint 与恢复

- Manifest 是当前有效 Segment 集合和数据库配置的权威来源，更新必须可原子恢复。
- Checkpoint 是向量：记录 Commit Log 位置以及每个 Shard WAL 的安全位置；这些位置之前的已提交数据必须全部进入已发布 Segment。
- 只有相关分片都安全持久化且 Manifest 已发布后，才能推进对应 Shard Checkpoint；只有不再被任何未决或已提交事务引用的 WAL 段才能删除。
- 恢复流程：加载最近有效 Manifest 和 Checkpoint，扫描其后的 Commit Log 与各 Shard WAL，按 `batch_id` 关联 PREPARE 和 COMMIT，再按 CommitVersion 重放完整批次。
- 恢复测试必须记录 WAL 大小和恢复耗时，并以 1 亿点规模下 60 秒内恢复为目标反推 checkpoint 周期。

Manifest 发布、Checkpoint 推进和 WAL 删除的顺序必须是：

```text
Segment 写完并 fsync
-> Manifest 原子发布
-> Checkpoint 持久化
-> 删除已安全覆盖的 Shard WAL / Commit Log 段
```

## 资源预算与调度

512 MiB 是进程 RSS 上限，不是可全部分配给数据结构的预算。默认将可控内存限制在约 384 MiB，预留约 128 MiB 给代码、线程栈、分配器碎片和临时对象：

- active 与 immutable MemTable：160 MiB。
- 块缓存：64 MiB。
- 16 个并发查询工作区合计：64 MiB。
- 刷盘与合并缓冲：64 MiB。
- 索引和元数据：32 MiB。

这些值必须集中配置和统计，不能散落为魔法常量。超过软水位时优先降低后台并发；接近硬水位时冻结 MemTable、加快刷盘并对写入背压。

CPU 使用采用共享任务队列和最多 4 个执行 token。前台读写优先；刷盘高于合并；过期重写和深度合并最低。16 个查询请求表示接口并发，不代表创建 16 个持续占用 CPU 的工作线程。

## 面向高速写入的实现要求

- 主路径只做全批校验、一次路由、分片 WAL 批量追加、连续内存追加和版本发布。
- 不在前台写入路径执行压缩、文件合并或全局索引重建。
- 避免每点分配、虚函数层层调用、全局 map 查找和随机磁盘写。
- 批量大小、Group Commit 等待时间、MemTable 阈值和时间窗口大小必须可配置并进入基准报告。
- 1 亿点 60 分钟的最低平均速率约为 27,778 点每秒；工程目标应留有最终刷盘和合并余量，基准阶段以至少 50,000 点每秒的前台持续能力作为调优参考，而不是验收承诺。
- 必须分别测试均匀序列分布和单个或少数热点序列。优化均匀负载时不得掩盖热点负载的锁等待。

## Benchmark 自测规范

在基本功能可用后，先运行可重复 benchmark 找出瓶颈，再修改架构。必须提供独立 benchmark 可执行程序或脚本，不能只依赖单元测试计时。

### 可重复性

- 固定并打印随机种子、数据库配置、机器信息、编译模式和提交版本。
- 每种负载至少包含预热，并重复 3 次；报告中位数及波动范围。
- 每轮使用新数据库目录或明确执行受控恢复，不复用未知状态的数据目录。
- 输出机器可读的 JSON 或 CSV，同时打印简短摘要。
- benchmark 完成后必须执行正确性抽查，性能结果不能替代原子性和排序验证。

### 最小负载矩阵

1. 写入基线：1、2、4 个写线程；batch size 为 1、100、1000、5000；1 万条均匀序列。
2. 热点写入：80% 数据写入 1%、10% 的序列，并单独测试单一热点序列。
3. 非法输入：注入重复时间戳、倒序时间戳和低于 expire cutoff 的点，验证整批零影响并测量校验开销。
4. 刷盘压力：持续写到多次 MemTable 冻结，观察前台吞吐、immutable 队列和背压。
5. 查询基线：选择 1、10、100、1000 条序列，覆盖短、中、长时间范围，记录 1 和 16 查询线程结果。
6. 混合负载：4 写、16 查，同时开启刷盘、合并和过期处理，至少先运行 10 分钟用于调优，最终验收运行 60 分钟。
7. 恢复：在不同 WAL 大小下强制终止，记录恢复耗时、重放批次数和恢复正确性。

### 必须记录的指标

- 写入：points/s、batches/s、batch latency p50/p95/p99、校验失败数。
- 提交：各 Shard WAL 字节数、fsync 次数与耗时、Commit Log 耗时、提交队列等待时间。
- 并发：每个 Shard 的请求数、热点比例、锁等待或队列等待。
- 后台：flush bytes/s、compaction bytes read/write、写放大、Segment 数量和平均大小。
- 查询：queries/s、Next 延迟、总延迟 p50/p95/p99、读取块数、块统计命中数。
- 资源：峰值 RSS、CPU、磁盘占用、打开文件数和背压持续时间。

### 性能问题定位顺序

1. 先确认是否因 batch 太小导致 fsync 过多。
2. 再确认 CommitCoordinator、单个热点 Shard 或时间戳状态锁是否成为瓶颈。
3. 再检查 flush 是否落后、immutable 是否堆积和是否频繁背压。
4. 再检查小 Segment、过度 compaction 和写放大。
5. 最后才优化压缩算法、缓存和细粒度无锁结构。

不得在没有 profile、等待时间或吞吐对比数据时引入无锁队列、多级缓存或复杂分片迁移。

## 实施顺序

1. 建立接口、错误类型、稳定路由、追加式 MemTable 和严格时间戳/过期边界校验，先通过单线程正确性测试。
2. 实现 Shard WAL PREPARE、Commit Log COMMIT、CommitVersion、整批 ABORT 和崩溃重放。
3. 实现不可变 Segment、Series Directory、Block Index、Manifest、Checkpoint 和范围查询。
4. 实现固定读取视图、流式多路归并、窗口聚合和 Cursor 资源释放。
5. 实现时间窗口合并、逻辑过期、延迟文件回收和 WAL 段安全回收。
6. 完成基础 benchmark 和指标采集，先提交性能问题清单，再根据数据调优。
7. 加入统一内存预算、背压和 CPU token，完成 1 亿点导入、60 分钟混合负载、恢复测试和至少 50 次故障注入。

每个阶段都必须保持可运行、可测试，不要一次性实现所有优化后再验证正确性。

## 测试与完成标准

至少覆盖：

- 同一序列严格递增、相同时间戳、批次内相邻乱序、被其他序列穿插的乱序、跨批次乱序和过期边界拒绝。
- 非法点位于批次开头、中间和结尾时，批次中所有合法点也必须保持不可见，`latest_timestamp` 和 reservation 不得被污染。
- 两个并发批次写同一序列时，验证顺序必须与最终提交顺序一致，不得同时基于同一旧时间戳通过。
- 跨多个分片的 WriteBatch 正常提交、校验失败和崩溃恢复原子性。
- 故障发生在部分 Shard PREPARE 后、全部 PREPARE 后、COMMIT 前后、部分 APPLY 后和 PUBLISH 前后时，恢复结果必须全有或全无。
- `[start, end)` 边界、空范围、非法范围及 `(timestamp, series_id)` 排序。
- 查询开始后并发写入、推进过期边界和发布合并文件，已有 Cursor 结果不变。
- 五种聚合、末窗口截断、空窗口和块统计快速路径。
- 整窗口过期删除、部分窗口重写、旧快照延迟回收。
- 统一内存预算、背压、热点序列、4 写 16 查及后台任务并发。
- 在 WAL 写入、Segment 完成、Manifest 发布前后、合并和删除前后注入故障。

提交实现前必须报告：功能测试结果、写入吞吐、查询吞吐和延迟、峰值 RSS、CPU、磁盘占用、WAL 大小、恢复时间及故障注入结果。没有测试数据时，应明确写“尚未验证”，不得把设计目标写成已经达到的事实。

## 代码修改纪律

- 优先保持架构不变量，再做局部性能优化。
- 不要引入与课程需求无关的网络协议、分布式一致性或外部数据库依赖。
- 文件格式和 Manifest 格式必须有版本号；格式变化需要兼容策略或明确迁移工具。
- 所有后台任务必须可停止并在关闭流程中安全收敛。
- 错误必须通过 `Result` 返回或转换为明确状态，不能用未定义的部分提交代替错误处理。
- 修改写入、文件发布或回收流程时，必须同时增加相应故障注入测试。
- 不得通过排序输入来掩盖时间戳乱序，不得把非法批次拆成若干合法子批次提交。
- 不得把 Shard WAL 的 PREPARE 当成已提交；只有 Commit Log 中存在有效 COMMIT 才是恢复和可见性的提交依据。
- 优先完成基本功能和 benchmark；性能优化必须附带优化前后同配置对比。

## 参考资料

- InfluxDB TSM 存储引擎：<https://docs.influxdata.com/influxdb/v1/concepts/storage_engine/>
- Prometheus 本地 TSDB 存储：<https://github.com/prometheus/prometheus/blob/main/docs/storage.md>
- LevelDB 实现说明：<https://github.com/google/leveldb/blob/main/doc/impl.md>
