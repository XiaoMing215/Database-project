# 需求到测试证据映射

以 `项目需求.md` 为权威。下表仅标识可复现测试入口；是否通过量化目标以 `docs/final-report.md` 的实测结果为准。

| 需求 | 测试或证据入口 | 当前覆盖 |
| --- | --- | --- |
| F1 单点、批量、严格递增、批次原子性 | `phase01_contract`、`phase02_validation`、`phase03_commit`、`phase09_fault_matrix` | 功能测试覆盖 |
| F2 `[start,end)`、排序、流式 Cursor | `phase05_query`、`phase06_snapshot`、`phase07_compaction` | 功能测试覆盖 |
| F3 五种窗口聚合及边界 | `phase05_query`、`phase05_fault` | 功能测试覆盖 |
| F4 过期、幂等、旧读取视图、回收 | `phase06_expire`、`phase06_snapshot`、`phase07_reclaim`、完整验收混合负载 | 功能测试覆盖；规模待验收 |
| F5 4 写 16 查及后台任务 | `phase08_bench`、`run-bench.sh --soak`、`run-acceptance.sh --full` | 小/中规模覆盖；1 亿点长测待验收 |
| 1 亿点、1 万序列、均匀/热点 | `run-bench.sh --matrix`、`run-acceptance.sh --full` | 热点短基线完成；1 亿点待验收 |
| 4 核、512 MiB RSS、60 分钟导入 | `run-acceptance.sh --full` 的 CPU 亲和性、计时与 RSS JSON | 待完整运行 |
| 已有 1 亿点上的 60 分钟混合读写 | `run-acceptance.sh --full` 的 `mixed.jsonl` | 待完整运行 |
| 1 亿点异常退出后 60 秒恢复 | `crash_probe`、`recovery_probe`、`run-acceptance.sh --full` | 小规模覆盖；1 亿点待验收 |
| 至少 50 次故障注入 | `phase09_fault_matrix`、`run-fault-matrix.sh`、`docs/fault-matrix-results.jsonl` | 69 次独立崩溃通过 |
| 可重复脚本和完整指标 | `scripts/run-bench.*`、`scripts/run-fault-matrix.*`、`scripts/run-acceptance.*`、阶段报告 | Linux Bash 已运行；PowerShell 当前环境未运行 |
