# Project 2 单机时序数据库

这是一个 C++20 静态库，目标名为 `tsdb`，无需启动服务。助教可直接从源码构建、运行测试，并通过统一入口生成中文报告。建议先阅读[查询与测评口径](docs/BENCHMARK.md)，设计见[引擎架构](docs/ARCHITECTURE.md)。

## 1. 从源码构建

使用 Linux、CMake 3.20 及以上、支持 C++20 的编译器（开发机 GCC 12.3）、pthread、Python 3.11、Bash、GNU coreutils、Git、taskset 和 findmnt。执行测评需要至少 4 个可用逻辑核。选可写的持久文件系统，不要将项目或实验数据放在 tmpfs。所有命令在项目根目录运行。

收到交付包后，在空目录中运行以下两条命令。若包名不同，替换为实际文件名。已有 Git 工作区可跳过解压。

```bash
tar -xzf tsdb-source.tar.gz
cd tsdb
```

在项目根目录逐条执行，任意一步失败就停下检查。第一条命令仅在源码包附带清单时执行校验。

```bash
if test -f SOURCE.sha256; then sha256sum -c SOURCE.sha256; fi
df -h .
cmake -S . -B out/release -DCMAKE_BUILD_TYPE=Release
cmake --build out/release -j 4
ctest --test-dir out/release --output-on-failure
```

CTest 包含数据库读写与故障注入。只有命令返回 0 且未报告失败才算通过。请勿复用他人生成的 CMakeCache。若该目录已构建过，可另选新目录，并在下列命令后追加 `--build 新目录`。

## 2. 先跑小规模，再选目标测试

先用 smoke 检查环境，确认出现 `smoke 执行成功` 和 `3/3 轮通过` 后再运行 medium。**medium 需要工作盘至少有 5 GiB 可用空间，只执行一次命令。** 它独立建库三轮，各写 4000 万点，随后在各自的库执行规定查询、五种聚合和重开复查。三轮共写入 1.2 亿点，三个库都会保留。

```bash
python3 scripts/benchmark.py smoke
python3 scripts/benchmark.py medium
```

### 查看结果

终端显示报告路径。以退出码 0、`medium 执行成功`、`3/3 轮通过` 和报告中的三轮复查通过为准。下面是 12 月 23 日实测数据按新版格式显示的示例。耗时和吞吐随机器及负载变化，示例数值不作为通过门槛。

```text
medium 执行成功 · 总耗时 221.334 秒
3/3 轮通过 · 每轮 4000 万点 · 导入中位数 36.257 秒 · 1,103,239 点/秒
每次返回 1000 万点 · 各轮 Scan P50 中位数 1152.187 毫秒
完整报告 /项目目录/reports/本次编号/REPORT.md
```

| 默认位置 | 内容 |
|---|---|
| `reports/<编号>/REPORT.md` | 首屏查看整次耗时、规模、空间和三轮对照表。写入吞吐含刷盘合并，Scan P50 含完整读回与核对。 |
| `reports/<编号>/summary.json`、`raw/`、`logs/` | 运行参数与统计、原始结果、各轮日志。遇到“未完成”先看报告中的错误和对应日志。 |
| `benchmark-data/<编号>/` | 同编号的数据库和运行文件。每次新建目录，旧结果保留。 |

可追加 `--data /绝对路径/数据 --reports /绝对路径/报告` 指定位置。两个目录必须分开，不能互相包含。报告表头的库大小按逻辑字节统计，工作目录峰值按秒采样。

### 大规模验收（可选）

全量验收选 full（1 亿点导入，另含一小时混合负载与崩溃恢复）。旧课程协议选 course（8 亿点导入加 4 亿点追加）。以下命令按需单独执行，至少需 20 GiB 空闲空间，执行前另估实际峰值。

```bash
python3 scripts/benchmark.py full --allow-large
python3 scripts/benchmark.py course --allow-large
```

三个档位的每次规定 Scan 都要读完 100 个分散 ID 的 1000 万条记录。每个 ID 取 10 万条。写入分布和并发方式见[测评说明](docs/BENCHMARK.md)。

## 3. 教师统一功能测评（独立）

此步骤需要教师上游仓库，普通短测不需要。网络不可用时可将 B 设为已有干净的固定版本 Git 工作区，跳过下方 clone 和 checkout。不要修改教师程序或断言。

```bash
export LAB="$(mktemp -d "$PWD/out/teacher.XXXXXXXX")"
export B="$LAB/upstream" W="$LAB/worker/tsdb_worker"
git clone https://github.com/iamrainyday/tsdb-benchmark.git "$B"
git -C "$B" checkout --detach fa40f146d996ad614187947cd5ec76593ebd388a
cmake -S integration/teacher -B "$LAB/native" -DTEACHER_ROOT="$B" -DCMAKE_BUILD_TYPE=Release
cmake --build "$LAB/native" --target teacher_adapter -j 4
cmake -S "$B" -B "$LAB/worker" -DCMAKE_BUILD_TYPE=Release -DTSDB_IMPL_LIB="$LAB/native/libteacher_adapter.a" -DTSDB_EXTRA_LIBS="$LAB/native/libteacher_core.a"
cmake --build "$LAB/worker" --target tsdb_worker -j 4
python3 scripts/benchmark.py quick
python3 scripts/benchmark.py standard
```

要求同一套件内 13 组、21 项全部通过，保留上游 report.json 和日志。正式版需核对 50 次实际故障注入。教师测试检查功能和正确性，不替代性能测评。采用 4 核、512 MiB、种子 20261210。

## 4. 在自己的程序中使用

包含 `<tsdb/engine.h>` 并链接 `tsdb`。使用 `Engine::Open(directory, Config{})` 创建或重开库。单个进程持有数据库。按每个 ID 严格递增写入，检查 Result，再对 Scan 或 Aggregate 的 Cursor 调用 Next 至结束或显式 Close。已有库的分片和时间窗口配置必须匹配 META。

交付时用 `python3 scripts/package.py tsdb-source.tar.gz` 生成新包，文件名必须未占用。仅打包源码、构建配置、说明和脚本，生成 SOURCE.sha256。不要整体打包服务器家目录。
