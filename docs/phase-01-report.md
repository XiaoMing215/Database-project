# Phase 1 工程骨架与公共契约验收记录

日期：2026-11-19（Asia/Shanghai）

## 已完成

- C++20/CMake 静态库和 `phase01_contract` CTest 目标；公开头文件定义数据点、聚合结果、错误码、`Result<T>`、`Cursor<T>`、配置及 Engine 接口。
- 稳定的 SplitMix64 V1 序列哈希与按配置分片路由。默认 8 个分片、1 小时时间窗口。
- `Engine::Open` 创建并同步 `META`，记录格式版本、哈希算法、分片数、时间窗口与校验值；重开验证配置，拒绝损坏、未知版本或不一致配置。发布采用不会覆盖现有 `META` 的原子硬链接安装。
- `Put`、`WriteBatch`、`Scan`、`Aggregate`、`ExpireBefore` 未实现时返回 `NotImplemented`，非法批次、范围和窗口参数优先返回 `InvalidArgument`；没有假成功或数据提交。
- 独立纯内存参考模型，包含按输入顺序的整批校验、范围扫描、五种聚合和过期边界语义。D8 决策：初始 cutoff 为 `int64_t` 最小值、版本 0；相同 cutoff 返回该 cutoff 最后一次推进时的版本，不创建新版本。Engine 的真实过期提交留待 Phase 6。

## 实跑命令与结果

| 命令 | 结果 |
| --- | --- |
| `pwd` | `/home/zym/database/db-project2` |
| `git status --short --branch` | 顶层在父目录；当前项目显示 `?? ./`，无本项目已跟踪文件 |
| `cmake -S . -B build/debug -DCMAKE_BUILD_TYPE=Debug` | 退出码 0；GCC 11.4.0、CMake 3.22.1 |
| `cmake --build build/debug --config Debug` | 退出码 0；库和测试程序构建成功 |
| `ctest --test-dir build/debug -C Debug --output-on-failure` | 退出码 0；1/1 测试通过 |
| `ctest --test-dir build/debug -C Debug -R phase01 --output-on-failure` | 退出码 0；1/1 测试通过 |

测试覆盖固定哈希向量、非法配置、创建与重开、配置不匹配、损坏/截断/超长 META、缺失 META、错误路径、未实现接口、非法范围及窗口、参考模型的整批零影响和 D8 幂等语义。Phase 1 无 WAL，故障路径限于元数据损坏和缺失；进程崩溃注入属于后续持久化阶段。

## 未验证与剩余风险

写入吞吐、查询吞吐及延迟、峰值 RSS、CPU、磁盘占用、WAL 大小、恢复时间和故障注入累计次数：**尚未验证**。Engine 尚未实现写入、查询、聚合及过期提交，不满足项目最终功能验收。`META` 发布使用 Linux/POSIX 文件同步语义，其他平台尚未验证。配置元数据同步后立即异常退出的耐久性尚未进行独立进程故障测试。

Phase 1 验收通过后可进入 Phase 2；Phase 2 的内部校验不能作为对外持久化写入成功。
