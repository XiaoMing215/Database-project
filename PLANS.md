# Project 2 时序数据库分阶段实施计划

## 0. 计划状态与依据

- 状态：Phase 1–9 已实现并通过各自阶段功能测试。按用户 2026-11-26 的明确决定，Phase 10 中的一亿点容量以及受控 4 核/512 MiB 验收永久排除，不属于后续待办，也不得在本系统执行。实跑证据见 `docs/phase-01-report.md` 至 `docs/phase-09-report.md`。
- 需求权威：`项目需求.md`。架构约束：`AGENTS.md`。若两者冲突，以需求为准，先记录冲突再决定修改；本计划不修改上述文件。
- Phase 1 开始前本目录只有 Markdown 文档，没有构建目标或上一阶段测试。当前已创建 CMake、`include/`、`src/`、`tests/`、`docs/`；Git 顶层位于父目录 `/home/zym/database`，本项目文件仍未纳入跟踪。`如何多阶段实现.md` 是工作方法说明。
- 当前执行目标：单机磁盘持久化、严格写入顺序、批次原子性、并发读写、可恢复文件生命周期和小规模可重复 benchmark。原需求中的一亿点、4 核/512 MiB 及其长时间规模验收不再进入计划或执行队列。
- 任何阶段的局部通过不等于项目验收通过。未测指标一律标记“未验证”。

### 2026-11-21：审查缺口中的四项修复

- **恢复识别缺失 Commit Log**：新库先持久化空 Commit Log，并创建初始化标记。重开时，若日志缺失且 `NEXTID` 表明存在未被 Checkpoint 覆盖的操作，返回 `CorruptLog`；若 Checkpoint 已覆盖全部操作，则安全重建空日志并将 Checkpoint 的日志偏移重置为零。覆盖日志丢失、已 Checkpoint 日志移除以及重开后继续写入。
- **查询资源上限**：新增运行时 `query_file_limit`（默认 256）和 `query_source_bytes`（默认 4 MiB）。查询在构造 Cursor 前限制候选 Segment、固定的内存表/块索引引用及单文件元数据读取；超过上限返回 `ResourceExhausted`，不返回部分结果。它控制单次查询的这部分资源，不代表进程级 RSS 已得到统一限制。
- **自动合并和物理过期**：每个窗口达到可配置 `compaction_trigger_segments`（默认 4）后调度后台合并；`ExpireBefore` 后自动调度需要清理的窗口。自动合并延迟 1 秒，并在维护工作线程执行；旧 Cursor 仍由文件引用保护。自动任务单独计数，失败会令引擎进入 fatal 状态。新增自动合并发布前崩溃恢复测试。
- **Manifest 容量一致性**：读取前检查文件长度；发布时使用相同的 16 MiB 上限和 100000 条上限。用 2000 条长元数据项验证超过旧版 1 MiB 的 Manifest 可重读，并用稀疏超限文件验证明确报错。
- **测试证据**：`cmake --build build/debug -j4` 成功；`ctest --test-dir build/debug --output-on-failure` 为 19/19 通过；`cmake -S . -B build/release -DCMAKE_BUILD_TYPE=Release`、`cmake --build build/release -j4` 成功；`ctest --test-dir build/release --output-on-failure` 为 19/19 通过。新增 `remaining_four_fixes` 回归测试，其功能场景最多使用 4 个点；Manifest 样本 2000 项。
- **当时的剩余风险**：本条是 2026-11-21 的历史状态；全局写锁、Group Commit、日志回收、Flush 锁内复制和 WAL 尾部恢复已被后续修复。当前剩余项以 2026-11-26 记录为准。

### 2026-11-22：集中验证的四项修复

- **WAL 尾部流式恢复**：恢复按 Commit Log 顺序逐条读取；每个 Shard WAL 只在 COMMIT 声明它时顺序匹配 PREPARE，孤儿记录逐条跳过并最终校验。单条日志记录仍受 64 MiB 格式上限约束；恢复中的 MemTable 块超过配置硬上限时明确返回 `ResourceExhausted`。
- **启动 Segment 分块扫描**：恢复 Segment 时用 64 KiB 缓冲校验文件，用最多 64 MiB 的目录/索引和一个 4 KiB 数据块逐点恢复时间戳状态；不再为启动校验解码整文件。Manifest v1 格式不变，最早时间只保存在运行时元数据中。合并路径仍会完整物化 Segment，未宣称解决它的内存上限。
- **并发查询引用总预算**：运行时配置 `query_total_source_bytes` 默认 64 MiB；多个 Cursor 的固定引用共用原子预算，超限返回 `ResourceExhausted`。Scan、普通聚合及块统计快速路径在 `Close()`、自然结束和析构时释放额度。该额度只统计固定查询源引用，不是整进程 RSS 上限。
- **避免重复自动合并部分过期窗口**：自动调度时检查 Segment 最早时间，若已无低于 cutoff 的点且文件数未达合并阈值，不再仅因 cutoff 落在窗口内部就重写同一文件。cutoff 再次前进后仍可触发物理清理。
- **测试证据**：`cmake -S . -B build/debug -DCMAKE_BUILD_TYPE=Debug` 与 `cmake --build build/debug -j4` 成功；定向测试 9/9、Debug 全量 21/21 通过。`cmake -S . -B build/release -DCMAKE_BUILD_TYPE=Release`、`cmake --build build/release -j4` 成功；Release 全量 21/21 通过。新增 `phase09_streaming_recovery` 和 `fix_batch_regression`，覆盖孤儿 PREPARE、重开、低内存拒绝、Segment 校验损坏、部分过期的重复调度、查询超额与 Cursor 释放。单场景最大 601 点，没有扩大样本到 3000 点以上。
- **当时的剩余风险**：本条是 2026-11-22 的历史状态；除合并整文件物化和进程级统一预算外，其余列举项已由后续修复覆盖。

### 2026-11-23：三个较小缺口的局部修复

- **日志物理空间**：Checkpoint 持久化后，对其已覆盖且达到阈值的 WAL/Commit Log 前缀执行 Linux hole punch 并同步；保留原日志偏移，所以崩溃恢复仍从相同 Checkpoint 位置开始。默认阈值 4 MiB，可配置。回收失败只计入 `log_reclaim_failures`，不撤销已发布的 Checkpoint。文件逻辑长度仍增长，且未实现 WAL 段轮换；不支持 hole punch 的文件系统不会得到物理回收。
- **Flush 快照复制**：在短锁区固定各序列的块引用及长度，解锁后直接按窗口收集点，去掉写锁内的整表点拷贝和排序。后台编码、Manifest/Checkpoint 发布顺序不变；分组和 Segment 编码仍会占用额外内存，尚未实现完整 immutable 队列。
- **宽范围查询的文件数限制**：默认不再以 256 个候选 Segment 拒绝查询；Segment 文件句柄按读取块时临时打开，Cursor 仍保留文件生命周期引用。用户仍可设置 `query_file_limit`，单查询/并发查询内存额度继续生效。测试在 64 文件句柄软上限下扫描 300 个 Segment、300 个点成功。
- **测试证据**：`cmake -S . -B build/debug -DCMAKE_BUILD_TYPE=Debug`、`cmake --build build/debug -j4` 成功；定向测试 6/6、Debug 全量 22/22 通过。`cmake -S . -B build/release -DCMAKE_BUILD_TYPE=Release`、`cmake --build build/release -j4` 成功；Release 全量 22/22 通过。新增 `small_remaining_fixes`，覆盖实际磁盘块下降、回收后重启与回收期间崩溃、并发 Flush 快照、低句柄限额宽查询；单场景最多 400 点。
- **当时的后续边界**：全局写入锁、Group Commit 和日志轮转现已修复；仍保留 immutable MemTable 队列、合并内存上限和整进程统一资源预算问题。

### 2026-11-23：两个待验证的小修复

- **查询候选元数据预算**：候选 Segment 列表现在与 MemTable 引用、块索引一起计入单查询额度，并进入并发 Cursor 的原子总额度。超限返回 `ResourceExhausted`，失败路径不保留额度。计数在 Cursor 生命周期内采取保守值，即候选列表转换为读取源后仍保留这部分额度。
- **崩溃遗留 Segment 临时文件**：打开数据库的孤儿清理会删除 `shard-*/window-*/segment-*.tsm.tmp` 并同步所在目录，避免上次进程在 Segment 原子改名前退出后，同一代 Flush 因 `O_EXCL` 持续失败。Manifest 已发布的 `.tsm` 文件仍按原有 live 集合保护。
- **验证状态**：按照用户要求，本次只完成实现并补充小型回归条目，尚未运行配置、构建或测试。上一节的 22/22 结果早于本次修改，不能作为这两项通过的证据。

### 2026-11-23：WAL / Commit Log 代际轮转修复

- **问题与替代方案**：此前的 Linux hole punch 只释放已覆盖前缀的物理块，日志逻辑长度仍持续增长，并依赖文件系统能力。本次改为真正的日志代际轮转；保留旧的回收指标字段仅用于源码兼容，不再执行打洞。
- **持久化协议**：Checkpoint 升级为可向后读取 CP1–CP3 的 `TSDBCP4`，新增活动日志代际。Flush 固定日志偏移后写 Segment、发布 Manifest；最终短锁区把旧代日志在固定偏移之后的尾部复制并同步到新代，随后发布指向新代且偏移为零的 Checkpoint。Checkpoint 成功前旧代始终是恢复权威；成功后新代包含快照之后的并发提交。只有发布成功后才删除旧代日志，启动时按 Checkpoint 清理未发布的新代或残留旧代。
- **故障与边界覆盖**：新增 `before_log_rotation`、`after_log_rotation_copy`、`after_log_checkpoint` 三个进程崩溃点，均以 400 点小样本重开核对。另在 Flush 固定快照后并发提交第 101 点，验证尾部复制后无需再次 Flush 也能重启恢复；验证旧代文件实际消失、新代继续追加、缺失活动日志和越界 Checkpoint 仍被区分处理。
- **指标**：新增 `log_rotations`、`log_bytes_reclaimed` 和 `log_rotation_failures`；旧 `log_reclaim_*` 字段保留为零值兼容字段。回收失败不破坏已发布的新代，只计入失败指标并保留可由后续启动清理的文件。
- **测试证据**：Debug 配置与全量构建成功；`small_remaining_fixes` 定向测试通过；修正恢复用例后 `phase09_recovery` 1/1 通过；最终完整重建后，`ctest --test-dir build --output-on-failure -j2` 为 22/22 通过，总耗时 55.54 秒。此前“查询候选元数据预算”和“Segment 临时文件清理”也随 `small_remaining_fixes` 一并首次得到实跑验证。未运行 Phase 10 的亿点或长时间规模验收。
- **后续更新**：Group Commit 已于 2026-11-26 实现；仍保留 immutable MemTable 队列、合并内存上限、整进程统一资源预算及日志轮转短锁停顿的小规模 benchmark 风险。

### 2026-11-26：分片并行 PREPARE 与 Group Commit

- **全局顺序与短临界区**：Put、WriteBatch 和 ExpireBefore 进入同一个有界 mutation 队列，由协调线程确定调用顺序。完整校验和时间戳 reservation 按队列顺序建立；WAL/Commit Log 同步期间不持有数据库全局状态锁。查询只能在整组 COMMIT 完成、所有请求依次 APPLY 后看到新版本。
- **分片并行**：新增最多 4 个固定 Shard 工作线程。一个提交组中，各 Shard 的 PREPARE 任务并行执行；同一 Shard 的多个请求按版本顺序合并写入。线程池为引擎常驻资源，不按请求创建线程。
- **Group Commit**：默认最多收集 64 个连续写请求并等待 200 微秒；每个相关 Shard 对整组只执行一次 fsync，Commit Log 对整组 COMMIT 记录只执行一次 fsync。每个 WriteBatch 仍保留独立 CommitVersion、独立校验结果和跨分片原子性。ExpireBefore 是队列屏障，不与跨边界写入混组。
- **背压和故障**：mutation 队列默认上限 1024；MemTable reservation 达到硬上限时先完成已接受前缀或等待 Flush。PREPARE 失败不写 COMMIT并进入 fatal；Commit Log 同步失败令整组返回 OutcomeUnknown 并进入 fatal。自动 Flush 增加 running 状态，避免同一水位重复调度，并在并发写入残留达到软水位时重新排队。
- **新增指标**：`group_commits`、`grouped_write_requests`、`max_write_group_size`、`max_parallel_shard_prepares`，并由 benchmark JSON 输出。
- **新增测试**：`write_group_commit` 覆盖 16 个并发请求合并 fsync、不同请求跨 Shard 并行、同序列 reservation、Group Commit 同步失败恢复、多 Shard PREPARE 失败和 ExpireBefore 屏障。测试数据保持几十点规模。
- **测试证据**：新增测试连续独立运行 3 次均通过；最终 Debug 全量 23/23 通过（33.21 秒），Release 全量 23/23 通过（29.29 秒）。未执行任何永久排除的规模验收。
- **永久排除的验收**：一亿点容量以及 4 核/512 MiB 限制不再作为“未验证风险”或后续事项，不执行相关验收。

### 2026-11-27：并发查询许可池与分阶段 Benchmark

- **查询许可池**：新增运行时 `query_concurrency_limit`，默认 16。Scan/Aggregate 在读取视图构造前等待许可，Cursor 自然结束、`Close()`、析构及所有失败路径均释放许可。它限制同时展开的查询视图和 Segment 来源数量，不占用写入或维护线程。
- **查询指标**：新增查询许可累计等待、Capture 累计时间、当前活动查询数和峰值活动查询数。
- **写入阶段指标**：新增校验/reservation、批量编号、并行 PREPARE 墙钟、Commit Log、APPLY/PUBLISH 的累计耗时；原有队列等待与各日志 fsync 指标继续保留。
- **维护阶段指标**：分别累计 Flush 和 Compaction 墙钟时间及执行次数。
- **Benchmark 流程拆分**：JSON 记录打开、预热、预加载、工作负载、最终 Flush、最终 Compaction、在线正确性核对、关闭、恢复打开和恢复核对；查询总延迟拆成 Cursor 打开与消费。只有在线及重开核对均成功才输出 `correctness=true`。
- **测试**：新增 `query_concurrency_pool`，覆盖并发上限等待、显式关闭、自然结束、析构和 Capture 失败释放；`phase08_metrics` 校验阶段计数；`phase08_bench` 解析输出并要求正确性与阶段字段同时存在。
- **测试证据**：定向查询池、指标和四种 benchmark 模式均通过；最终 Debug 全量 24/24 通过（41.44 秒），Release 全量 24/24 通过（32.82 秒）。测试只使用小规模数据，未执行永久排除的规模验收。

## 1. 建议的工程目录与验收约定

下列是计划目标，不预先创建实现文件。若 Phase 1 发现现有工具链或小组约定，先调整目录提案并记录原因。

```text
CMakeLists.txt
include/tsdb/        对外类型与接口
src/                 引擎、提交、分片、存储、读取、维护
tests/               单元、集成、模型对照、故障进程测试
bench/               独立 benchmark 与负载生成器
scripts/             可重复验收脚本
docs/                文件格式、协议决策、测试和验收报告
```

建议 CMake 测试标签或名称为 `phase01` 至 `phase10`；新增阶段必须保留前阶段回归测试。每阶段的基础验收命令为：

```powershell
cmake -S . -B build/debug -DCMAKE_BUILD_TYPE=Debug
cmake --build build/debug --config Debug
ctest --test-dir build/debug -C Debug --output-on-failure
```

Windows 的多配置生成器可能忽略 `CMAKE_BUILD_TYPE`，仍以 `--config Debug/Release` 为准。每个阶段列出的 `ctest -R phaseNN` 是未来测试命名契约，实施时需创建对应测试，否则不能把“无测试可跑”视为通过。Benchmark 使用 Release 配置。故障测试必须启动独立子进程，不能用普通异常模拟进程崩溃。

阶段记录建议写入 `docs/phase-NN-report.md`，包含实跑命令、退出码、关键输出、未验证项和风险。若需版本检查点，先征询是否初始化 Git；当前不能假设 `git status` 或提交命令可用。

## 2. 跨分片原子性协议的预审与决策门

`AGENTS.md` 规定 Shard WAL 的 PREPARE 与全局 Commit Log 的 COMMIT。该协议可以实现，但以下点尚未定义到足以编码的程度。Phase 3 开始前须在 `docs/commit-protocol.md` 固化选择，写出状态表、持久化顺序和崩溃矩阵；不要通过试错隐式决定语义。

| 编号 | 歧义或风险 | 建议的可验证选择 | 必须先解决的阶段 |
|---|---|---|---|
| D1 | COMMIT 已同步但 APPLY/PUBLISH 或响应前崩溃，调用者可能没有收到成功；若返回普通失败并重试会重复写入 | 定义“收到成功必持久且可见；未收到响应的操作结果不确定”。进程存活时，COMMIT 后 APPLY 失败进入 fatal/恢复，不返回可安全重试的普通校验错误。是否增加按 `batch_id` 查询结果或幂等重试接口须由小组决定 | Phase 3 |
| D2 | COMMIT Log 的同步失败可能已落盘，不能可靠地把事务声明为未提交；与“批次失败整批不生效”存在边界差异 | 校验失败保证零效果；持久化失败若提交结果不确定，则停止接受写入并恢复确认。测试区分明确拒绝、确定未提交和结果不确定；不能把不确定写成普通失败 | Phase 3 |
| D3 | `VALIDATE` 与 `RESERVE` 分开会使两个并发批次基于相同旧时间戳通过；旧 reservation ABORT 后，新 reservation 如何回滚也未写清 | 首版让 CommitCoordinator 串行排列 mutation，并在同一顺序下完成校验、reservation、COMMIT/ABORT 决定；分片 WAL 的编码和同步可并行。若后续放宽串行，必须给出每序列 reservation 队列及回滚证明 | Phase 2–3 |
| D4 | 候选版本留空洞，与“按顺序发布”之间缺少跳过 ABORT 的规则；`AGENTS.md` 还要求重启后不复用未持久化的候选 `batch_id`/版本 | 内存中可跳过已确定 ABORT；但未落盘的候选号在崩溃后无法从日志推知。须二选一：持久化号段上界以保证绝不复用，或修改约束为“已持久化/已返回的号不复用”。在选择前不编写标识生成器 | Phase 3 |
| D5 | 分片独立 Checkpoint 与 Commit Log 截断可能失配：某跨分片批次只在部分 Segment 中持久化；EXPIRE 记录被截断后还需知道最新 cutoff | 只允许回收已证明完整覆盖的全局提交前缀。每个 Shard WAL 安全位置、Commit Log 安全位置及截至该前缀的版本/cutoff 作为同一 Manifest/Checkpoint 代际发布；跨分片批次的所有子批次都已在有效 Segment 中后，才可跨过其 COMMIT | Phase 4、9 |
| D6 | Segment 发布与 MemTable 移交之间可能重复可见或漏读；快照包含文件集合和内存引用，但缺少原子切换点 | Manifest/读视图发布时，对同一数据源执行“旧 MemTable 或新 Segment”原子替换；已有 Cursor 固定旧集合。用 flush 与 Scan 并发屏障测试验证每点恰好一次 | Phase 4–6 |
| D7 | 多 WAL 在单块 SSD 上增加文件与 fsync，并不必然提高吞吐；每批至少涉及 PREPARE 与 COMMIT 两次持久化依赖 | 首版保持指定协议，但测量 batch size、fsync 次数、CommitCoordinator 等待、各 Shard 负载及写放大。若未达到目标，以实测瓶颈驱动调整，不宣称多 WAL 一定更快 | Phase 8 |
| D8 | `ExpireBefore(cutoff)` 同值幂等时返回哪个 CommitVersion、初始 cutoff 是什么，当前文档只给出概念 | 建议初始 cutoff 为 `int64_t` 最小值、版本 0；重复 cutoff 返回上次成功推进该边界的版本，不新增 EXPIRE 记录。需在 Phase 1 固化 API 测试 | Phase 1、6 |
| D9 | `AGENTS.md` 写块统计可加速聚合，但若块含未对当前快照可见的点，直接用统计会算入新提交 | 块统计仅在整块数据对读取版本均可见、时间范围完整落入聚合桶且不受 cutoff 截断时使用；否则逐点过滤。Segment 是否只包含已发布数据在文件格式设计时明确 | Phase 5–6 |
| D10 | 刷盘/过期回收后，重启如何恢复各序列的最后已提交时间戳，防止旧时间点再次写入，当前架构未指定 | 从已发布 Segment 的序列最大时间与 Checkpoint 后已提交 WAL 重建，或在 Manifest 持久化等价高水位；必须验证清理旧窗口后仍拒绝乱序点。高水位缓存不是恢复权威 | Phase 4、7、9 |

实现前必须同时写出以下状态表并由测试覆盖：

```text
无 PREPARE，无 COMMIT       -> 无数据
部分/全部 PREPARE，无 COMMIT -> 整批忽略，孤儿日志后续清理
全部 PREPARE，有 COMMIT     -> 整批重放或已在 Segment 中，恰好一次可见
有 COMMIT，缺失声明的 PREPARE -> 损坏并停止恢复，禁止部分服务
COMMIT 后部分 APPLY        -> 恢复时按 batch_id 幂等补齐
```

这些是待固化的协议细节，不是授权修改 `AGENTS.md`。若实现证明其中某条与原架构冲突，应报告具体反例和替代方案，由小组确认后再修改架构。

## 3. 阶段计划

### Phase 1 工程骨架与公共契约

- **目标**：建立可构建的 C++20/CMake 库与测试目标；定义 DataPoint、Result、CommitVersion、Cursor、错误码、Config、稳定路由函数和 Engine 接口。建立纯内存参考模型作为后续对照；记录 D8 的 API 决策。
- **不做**：真实持久化、后台线程、性能优化；未实现接口应明确返回 `NotImplemented`，不得假装成功。
- **文件**：新增 `CMakeLists.txt`、`include/tsdb/{types,result,engine,config}.h`、`src/{engine,config}.cpp`、`tests/{reference_model,phase01_contract}.cpp`、`docs/phase-01-report.md`；名称可随实际约定调整。
- **结构/接口**：`DataPoint{uint64_t,int64_t,double}`；`Result<T>`；`Cursor<T>::Next/Close`；`Engine::Put/WriteBatch/Scan/Aggregate/ExpireBefore`；稳定哈希版本和数据库配置。
- **不变量**：接口参数与错误边界明确；`shard_count` 与窗口大小是数据库创建配置，重开不得静默改变；未实现功能不产生成功结果。
- **测试**：单元测试类型与路由确定性、非法范围/窗口参数；集成测试创建和重开配置；故障测试可先验证损坏配置被拒绝（无 WAL 故障）。参考模型独立实现，不复用引擎关键算法。
- **验收命令/标准**：基础三命令及 `ctest --test-dir build/debug -C Debug -R phase01 --output-on-failure`；全部通过，至少一个测试被发现，公开头文件可由独立测试程序编译。
- **依赖**：本计划和 D8 结论。
- **风险/阻塞**：初始 cutoff 与同值幂等版本未确认；环境缺 C++20 编译器或 CMake；当前目录无 Git，不能使用 Git 检查点。

### Phase 2 序列分片、MemTable 与写入校验

- **目标**：实现稳定 `series_id -> shard` 路由、每片追加式 MemTable、按原输入顺序校验时间戳与 cutoff、整批校验失败零影响；把 D3 的串行协调首版落地。
- **不做**：WAL 或对外同步持久化成功承诺；此阶段通过内部测试入口验证，公开 Put/WriteBatch 不得虚称持久化完成。
- **文件**：新增 `src/{shard,memtable,write_validator,commit_coordinator}.*`、`tests/{phase02_validation,phase02_concurrency}.cpp`、`docs/phase-02-report.md`；修改 Engine 接线和 CMake。
- **结构/接口**：`Shard`、`ActiveMemTable`、`SeriesBuffer`、`committed_last_timestamp`、`reserved_last_timestamp`、`ValidateBatch`、`Reserve/Release`。
- **不变量**：每序列严格递增；重复、倒序、低于 cutoff 返回明确错误；一个点失败整批不改可见数据和时间戳状态；同序列并发批次按协调顺序处理，不能双双基于同一旧值通过。
- **测试**：单元测试批次内相邻及穿插乱序、重复时间戳、边界 cutoff、非法点在头/中/尾；集成测试 4 写均匀与单热点序列，和参考模型比较；故障测试注入 reservation 后、提交前的可控失败，确认全部释放。此处故障为逻辑注入，非崩溃持久化测试。
- **验收命令/标准**：基础三命令及 `ctest --test-dir build/debug -C Debug -R phase02 --output-on-failure`；所有断言通过，故意非法批次前后状态完全一致，重复运行并发测试无竞态结果。
- **依赖**：Phase 1，D3 决策。
- **风险/阻塞**：全局顺序协调可能成为性能瓶颈；规模资源验收现已永久排除。

### Phase 3 Shard WAL、Commit Log 与初版恢复

- **目标**：实现 PREPARE/COMMIT 协议、同步持久化、版本发布、启动重放，以及 Put/WriteBatch 的真正成功语义；固化 D1–D4。
- **不做**：Segment、Manifest 和 WAL 截断；测试数据库很小，恢复从完整日志开始。
- **文件**：新增 `src/{shard_wal,commit_log,recovery}.*`、`docs/commit-protocol.md`、`tests/{phase03_commit,phase03_crash}.cpp`、`docs/phase-03-report.md`；修改 Shard/Coordinator/Engine/CMake。
- **结构/接口**：`BatchId`、`PrepareRecord`、`CommitRecord`、`ExpireRecord`（编码可预留）、`CommitVersion`、`ApplyOnce(batch_id)`、`Recover()`、持久化检查和记录校验。
- **不变量**：COMMIT 前的 PREPARE 不可见且不可恢复为已提交；COMMIT 后相关分片全有；成功返回前 WAL 与 Commit Log 同步且版本已发布；同一 batch_id 不重复 APPLY；COMMIT 缺 PREPARE 必须报损坏。
- **测试**：单元测试编码/校验、日志截断和版本空洞；集成测试跨 2–8 分片写入、重启对照模型；独立子进程故障测试覆盖每个 Shard PREPARE 前后、COMMIT 前后、部分 APPLY、PUBLISH 前后，区分已确认成功与无响应操作。
- **验收命令/标准**：基础三命令及 `ctest --test-dir build/debug -C Debug -R phase03 --output-on-failure`；所有故障点重启后全有或全无，无半批；成功返回的数据重启后仍在；结果不确定场景按 D1/D2 的协议报告。
- **依赖**：Phase 2；D1–D4 确认并写入协议文档。
- **风险/阻塞**：fsync 失败的结果不确定语义需小组接受；单块 SSD 上双阶段同步可能影响导入吞吐；若平台缺少可靠文件同步/目录同步原语，需明确目标平台与降级边界。

### Phase 4 Segment、Manifest 与 Checkpoint

- **目标**：冻结 MemTable、按 shard + time window 刷成不可变 Segment；发布 Manifest，建立安全 Checkpoint 与 WAL 回收基础，并完成重启后数据可读。
- **不做**：查询优化、窗口聚合、Compaction；首版文件编码可用有版本号的 RAW_V1，但必须保持块级扩展接口。
- **文件**：新增 `src/{segment_writer,segment_reader,manifest,checkpoint,flush}.*`、`docs/{segment-format,checkpoint-protocol}.md`、`tests/{phase04_segment,phase04_publish}.cpp`、`docs/phase-04-report.md`；修改恢复与 CMake。
- **结构/接口**：Header、Series Directory、Data Block、Block Index、Footer、SegmentId、ManifestGeneration、`CheckpointVector`、`Freeze/Flush/Install`。
- **不变量**：新文件完整同步后才发布；只有 Manifest 引用的文件对新读视图有效；同一数据在 MemTable/Segment 移交时恰好一次；Checkpoint 与各 Shard WAL/Commit Log 形成安全前缀（D5/D6）。
- **测试**：单元测试块边界、负时间戳窗口归属、索引定位、CRC/版本；集成测试跨窗口刷盘重开与模型对照；子进程故障测试在文件完成、重命名、Manifest 发布、Checkpoint 前后终止，确保不丢已提交数据。
- **验收命令/标准**：基础三命令及 `ctest --test-dir build/debug -C Debug -R phase04 --output-on-failure`；全部通过；重启前后点集一致；故障后仅保留有效文件集合；Checkpoint 不越过任何未被全部覆盖的跨分片批次。
- **依赖**：Phase 3、D5/D6 协议；需确定同盘临时文件重命名和目录持久化策略。
- **风险/阻塞**：多 Shard WAL 的 checkpoint 安全证明最复杂；文件数量随分片和窗口增长；Manifest 原子替换跨平台语义需要验证。

### Phase 5 范围查询与窗口聚合

- **目标**：实现 `[start,end)` 的流式 Scan 和五种分序列 Aggregate；内存和 Segment 多路归并，聚合结果按 `(bucket_start,series_id)` 排序。
- **不做**：此阶段不承诺长时间并发 Cursor 的完整快照隔离；Phase 6 补齐对外一致性语义。此阶段不得将尚未完成的隔离实现标为满足 F2/F3。
- **文件**：新增 `src/{scan_cursor,merge_iterator,aggregate_cursor}.*`、`tests/{phase05_scan,phase05_aggregate,phase05_model}.cpp`、`docs/phase-05-report.md`；修改 Engine/CMake。
- **结构/接口**：`ReadSourceIterator`、`MergeCursor`、`AggregateCursor`、`AggregateResult`、块统计快速路径判定。
- **不变量**：不加载全部查询结果；Scan 先时间后序列排序；空区间与非法区间区分；每序列独立聚合，最后窗口截断，空桶不输出；块统计只在 D9 条件全部满足时使用。
- **测试**：单元测试同时间戳跨序列、窗口边界、COUNT 类型、SUM/AVG、空桶与截断；集成测试 MemTable/多 Segment 混合对照参考模型；故障测试截断块、损坏索引、读取中 I/O 错误，Cursor 返回明确错误并释放资源。
- **验收命令/标准**：基础三命令及 `ctest --test-dir build/debug -C Debug -R phase05 --output-on-failure`；随机小数据集逐条等于模型，游标内存随结果长度有界，读取错误不被吞没。
- **依赖**：Phase 4、D9 判定规则。
- **风险/阻塞**：大量序列和 Segment 导致迭代器/文件句柄爆炸；浮点 NaN、无穷值及求和精度的精确定义需在测试前固定。

### Phase 6 自动快照与逻辑过期

- **目标**：Scan/Aggregate 调用时固定版本、cutoff、MemTable 与文件集合；实现 ExpireBefore 单调/幂等/持久化，并保护旧 Cursor 的数据引用。
- **不做**：物理删除和部分窗口重写，交给 Phase 7；此阶段逻辑过期已经正确。
- **文件**：新增 `src/{snapshot_registry,expire}.*`、`tests/{phase06_snapshot,phase06_expire}.cpp`、`docs/phase-06-report.md`；修改 Commit Log、读取与 Engine。
- **结构/接口**：`ReadView{version,cutoff,memtable_refs,manifest_generation}`、`SnapshotRegistry`、`ExpireBefore(cutoff)`、Cursor 自动/显式 Close。
- **不变量**：读视图在接口调用时确定；查询后续写入和过期不改变已有 Cursor；新查询按新 cutoff 过滤；过期写入被拒绝；EXPIRE 与写入处于同一提交顺序；长查询不持有全局写锁。
- **测试**：单元测试 cutoff 前进、相等、回退、边界值；集成测试查询开始后写入、推进 cutoff、flush/Manifest 替换；子进程故障测试 EXPIRE 日志同步前后终止并重启验证 cutoff 与数据可见性。
- **验收命令/标准**：基础三命令及 `ctest --test-dir build/debug -C Debug -R phase06 --output-on-failure`；新旧 Cursor 结果分别等于各自开始时参考模型快照，Close 后引用计数归零，持久化过期边界重启一致。
- **依赖**：Phase 5，D8、D9。
- **风险/阻塞**：MemTable 原位追加与固定快照冲突，需要版本过滤或冻结视图；长期未关闭 Cursor 会保留文件和内存。

### Phase 7 Compaction 与物理回收

- **目标**：同一 shard/time window 内合并 Segment；发布新文件集合，延迟删除 retired 文件；整窗口过期直接回收，部分窗口在合并时过滤。
- **不做**：跨分片合并、任意单点删除、无数据支撑的层级/无锁优化。
- **文件**：新增 `src/{compaction_planner,compactor,reclaimer}.*`、`tests/{phase07_compaction,phase07_reclaim}.cpp`、`docs/phase-07-report.md`；修改 Manifest/资源管理/CMake。
- **结构/接口**：`CompactionTask`、`RetiredFile`、窗口状态、文件引用计数或等价 epoch、`InstallReplacement`。
- **不变量**：输入只来自同一 Shard 和窗口；新文件同步并在 Manifest 生效后才 retire 旧文件；活动快照引用旧文件期间不得删；合并不改变逻辑点集和版本可见性。
- **测试**：单元测试任务选择与窗口边界；集成测试多轮合并前后模型对照、旧 Cursor 持续读取；子进程故障测试合并输出中途、Manifest 替换前后和删除前后终止。
- **验收命令/标准**：基础三命令及 `ctest --test-dir build/debug -C Debug -R phase07 --output-on-failure`；全部通过；合并前后查询等价；过期窗口在无引用后确实释放空间，未关闭 Cursor 可继续读旧视图。
- **依赖**：Phase 6 和安全 Checkpoint/Manifest 实现。
- **风险/阻塞**：合并造成写放大和 CPU 抢占；部分过期窗口若不再自然合并，需可调度的清理任务以完成物理回收。

### Phase 8 Benchmark 与性能问题清单

- **目标**：建立独立可复现 benchmark、采集 Release 基线、找出前三个有证据的瓶颈；只在基线后实施有限的针对性优化。
- **不做**：凭直觉重写 WAL 协议、切换文件格式或降低 fsync/正确性要求；只运行受控小样本 benchmark。
- **文件**：新增 `bench/{tsdb_bench,workloads}.*`、`scripts/run-bench.ps1`、`docs/{benchmark-method,phase-08-report}.md`；修改 CMake 和必要的指标接口。
- **结构/接口**：固定 seed 的负载生成器、写/查/混合场景、JSON/CSV 输出、吞吐与延迟分位、RSS/CPU/WAL/flush/compaction 指标。
- **不变量**：同步持久化始终开启；相同配置、种子和机器条件比较前后版本；benchmark 后抽查数据正确性；后台任务计入导入计时。
- **测试**：单元测试负载生成器保证每序列递增及非法注入比例；集成测试 1/2/4 写、batch 1/100/1000/5000、均匀与热点、1/16 查、4 写 16 查短时混合；故障测试 benchmark 中杀进程并检查恢复流程可测。
- **验收命令/标准**：Release 构建 `cmake -S . -B build/release -DCMAKE_BUILD_TYPE=Release`、`cmake --build build/release --config Release`；`ctest --test-dir build/release -C Release -R phase08 --output-on-failure`；`scripts/run-bench.ps1` 按其帮助运行可重复矩阵，输出配置、seed、原始结果和前三个瓶颈证据。
- **依赖**：Phase 7；若评审需要下周提前观察性能，可在 Phase 3 后先运行写入子集，必须标注“不含 Segment/查询/合并”。
- **风险/阻塞**：测量环境、缓存和热身可能影响开发机小规模结果的可比性。

### Phase 9 故障恢复强化与 50 次注入

- **目标**：把初版恢复扩展到 Segment、Manifest、Checkpoint、Compaction、回收全生命周期，并用小规模故障矩阵验证协议边界。
- **不做**：新的用户接口和与故障定位无关的性能优化。
- **文件**：新增 `tests/{fault_runner,phase09_fault_matrix}.cpp`、`scripts/run-fault-matrix.ps1`、`docs/{fault-matrix,phase-09-report}.md`；按发现的问题局部修复恢复/存储代码。
- **结构/接口**：命名故障点、独立子进程控制、操作 oracle、重启验证器、故障点与结果记录表。
- **不变量**：已确认成功的数据不可丢；未 COMMIT 的批次不可见；COMMIT 后完整恢复；损坏不能被静默跳过造成半批；Manifest/Checkpoint 不越过未安全持久化数据；文件删除不损坏旧快照。
- **测试**：单元测试故障点触发与矩阵覆盖统计；集成测试多次重启后与模型对照；至少 50 次独立故障注入，覆盖写入、刷盘、文件发布、合并、回收，另外覆盖 Commit Log/Shard WAL 交界、尾部截断、同步失败和 EXPIRE。
- **验收命令/标准**：基础三命令及 `ctest --test-dir build/debug -C Debug -R phase09 --output-on-failure`；`scripts/run-fault-matrix.ps1` 产生至少 50 条带故障点、seed、重启结果的记录，全部满足 oracle；记录 WAL 总量与恢复耗时。
- **依赖**：Phase 7–8，D1–D7 已固化。
- **风险/阻塞**：普通杀进程不等于断电，真实掉电语义仍不同于当前故障注入。

### Phase 10 最终验收与交付

- **状态**：不进入执行队列。用户已明确禁止一亿点容量以及 4 核/512 MiB 验收；不得运行对应导入、长测或资源限制测试。
- **仍允许的验证**：小规模单元、集成、并发、恢复和故障注入测试，以及不会扩大数据规模的短 benchmark。

## 4. 阶段推进规则

每次只实施一个 Phase。提交该阶段报告、实际命令和测试证据后，再决定是否进入下一阶段。Phase 3、4、6、7、9 完成后安排一次只读审查，优先检查原子性、可见性、Checkpoint 和文件生命周期。发现 P0/P1 缺陷先修复并增加回归测试；不得以继续后续阶段掩盖未解决的基础错误。

开始 Phase 1 前，建议小组确认 D8；开始 Phase 3 前，必须确认 D1/D2 的崩溃和同步失败语义、D4 的未持久化候选号策略，并完成 D3–D5 的协议文档。若课程要求“任何返回错误的操作在之后重启也绝不出现”，必须先讨论 COMMIT 已落盘但响应失败的不可避免的不确定窗口及接口补救，不能仅靠现有 `Result<CommitVersion>` 推断客户端已经收到成功。
