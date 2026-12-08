# Phase 8 Benchmark 与性能问题清单

日期：2026-11-20（Asia/Shanghai）。实施前 Phase 1–7 回归 11/11 通过。本阶段只建立测量与问题清单，未修改写入协议或放松同步持久化。

## 实现与运行

新增独立 Release 基准 `tsdb_bench`、固定种子负载生成器、Linux Bash 与 PowerShell 矩阵脚本。每轮使用新目录，预热后计时，写入计时包含最终 Flush/Compact；完成后全量扫描、重开并再次核对。输出每轮 JSON，包含配置、延迟分位、WAL/Commit Log 实际 fsync 次数与耗时、分片请求和字节、协调器等待、块读取、RSS、CPU、磁盘、恢复时间等。新增参数边界、生成器顺序、非法批次、指标计数、短混合及不同 WAL 大小的异常退出测试。方法见 `docs/benchmark-method.md`。

| 命令 | 结果 |
| --- | --- |
| `cmake -S . -B build/release -DCMAKE_BUILD_TYPE=Release` | 成功 |
| `cmake --build build/release --config Release -j4` | 成功 |
| `ctest --test-dir build/release -C Release -R phase08 --output-on-failure` | 4/4 通过 |
| `bash scripts/run-bench.sh --binary build/release/tsdb_bench --output /tmp/tsdb-phase08-matrix-final-20261120 --matrix` | 46 配置、各 3 次，共 138/138 条正确结果，退出码 0 |
| `bash scripts/run-bench.sh --binary build/release/tsdb_bench --output /tmp/tsdb-phase08-smoke-final-20261120 --smoke` | 3/3 次正确，退出码 0；验证修复后的汇总路径 |
| `ctest --test-dir build/release -C Release --output-on-failure` | 15/15 通过 |
| `cmake -S . -B build/debug -DCMAKE_BUILD_TYPE=Debug`、`cmake --build build/debug --config Debug -j4` | 成功 |
| `ctest --test-dir build/debug -C Debug --output-on-failure` | 15/15 通过 |

三轮 10 分钟 4 写 16 查长测均完成并通过重启核对，原始记录保存在 `docs/benchmarks/phase08-soak.jsonl`。长测运行期间我修改了正在执行的脚本，导致其在三轮基准结束后的汇总阶段退出非零；三条 JSON 均完整且 `correctness=true`，随后修复的脚本已由 `--smoke` 和 `--matrix` 两条端到端命令验证。长测所用二进制 SHA-256 为 `cdf4210b3e0b39330211b0eabdebb505a053848ab6d473c2fa300ccd01b76bae`；它早于逐轮子进程隔离与 `Next` 延迟抽样修改，因此长测的 `peak_rss_kib` 是同进程逐轮累积的高水位，不能解释为各轮独立峰值。

## 基线数字

环境为 WSL2 Linux 6.18、Intel i5-13500H，16 个可见逻辑 CPU，未施加 4 核或 512 MiB 限额，项目源码尚未纳入 Git 跟踪。短矩阵每配置预热并重复 3 次；下表为中位数，原始数据见 `docs/benchmarks/phase08-short-matrix-final.jsonl`。

| 场景 | 吞吐 | p95 延迟 |
| --- | ---: | ---: |
| 4 写，batch 1，均匀 1 万序列 | 30 点/s | 312 ms/批 |
| 4 写，batch 100，均匀 1 万序列 | 4,532 点/s | 135 ms/批 |
| 4 写，batch 1000，均匀 1 万序列 | 42,488 点/s | 131 ms/批 |
| 4 写，batch 5000，均匀 1 万序列 | 185,510 点/s | 98 ms/批 |
| 16 查，1000 序列，长范围 | 1,544 查询/s | 21.5 ms/查询 |
| 短时 4 写 16 查，batch 1000 | 48,174 点/s、771 查询/s | 203 ms/批、131 ms/查询 |

10 分钟混合长测三轮的点吞吐中位数为 **2,063 点/s**，范围 1,610–2,865；查询吞吐中位数 **17.0 查询/s**，范围 12.5–26.9；写批 p95 中位数 **576 ms**，查询 p95 中位数 **5.47 秒**。三轮最终 WAL 为 27.1–48.2 MB，磁盘占用 44.3–78.5 MB，重开并完成全量核对需 330–610 ms；累计 RSS 高水位最高 395 MiB（不代表受控 512 MiB 验收）。后台每轮执行 126–213 次 Flush、12–21 次 Compact。短矩阵与长测时长、查询密度不同，不能直接互相替代。

独立异常退出恢复样本：101、1001、5001 点时 Shard WAL 分别为 2506、24106、120106 字节，重开时间分别约 1.24、2.19、1.98 ms；三种规模逐点恢复正确。小样本耗时受系统噪声影响，不能据此推断 1 亿点恢复时间。

## 有证据的前三项性能问题

1. **小批次同步成本**：4 写 batch 1 的中位吞吐只有 30 点/s，batch 1000 为 42,488 点/s，batch 5000 为 185,510 点/s。长测首轮 1.72 万批产生约 13.8 万次 Shard WAL fsync 和 1.72 万次 Commit Log fsync。需要保持同步持久化，后续评估批量、Group Commit 与提交等待时间。
2. **全局协调锁排队**：`DurableState::Write` 在持有同一锁期间执行所有 PREPARE 与 COMMIT 同步。三轮长测的四写线程累计协调器等待均约 1808–1813 秒/600 秒；同时查询 p95 达 2.8–6.8 秒。锁等待与同步依赖共同限制持续混合能力，需要先做等待剖析，再考虑保持版本顺序和原子性的局部并发改造。
3. **WAL 保留与恢复扫描**：Checkpoint 后仍保留所有 WAL/Commit Log；长测最终 WAL 27.1–48.2 MB，重开并核对约 330–610 ms。数据量增大时持续占用磁盘并增加恢复工作；Phase 9 必须验证安全前缀和 WAL 段回收，不能仅根据这三个样本外推 1 亿点目标。

## 未覆盖与风险

PowerShell 解释器 `pwsh` 在当前环境不可用，`run-bench.ps1` 未实跑；Linux 等价脚本已实跑。没有受控 4 核/512 MiB 环境，也未执行 1 亿点导入、60 分钟混合负载或 1 亿点异常恢复；这些目标均**尚未验证**。后台队列等待、背压持续时间、写放大、峰值打开文件数尚无完整计数；当前刷盘压力场景通过显式 Flush 多轮触发，自动阈值冻结仍是后续资源管理工作。短查询样本波动较大，不作为容量验收。下一阶段在不改变 COMMIT 权威或 Manifest/Checkpoint 顺序的前提下加强故障矩阵与安全回收。
