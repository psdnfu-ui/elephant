# elephant

YAML 驱动的 CSV 数据处理流水线，基于 Rust + Polars（v0.15.0）。

> **v0.15.0 新特性**: `input_columns`/`output_columns` 双向列裁剪、join 配对优化、流式分片 Phase2、表达式增强。

**workspace**: `elephant-interface` (接口) + `elephant-storage` (存储) + `elephant-context` (上下文) + `elephant-ops` (操作) + `elephant-core` (引擎) + `elephant-cli` (命令行)

支持通配符读取、压缩解压（tar/zip/zstd）、跨目录按文件名合并、去重、分组子 pipeline、多任务编排。

## 快速开始

```sh
# 安装（推荐）
cargo install --path elephant-cli --locked

# 或编译运行
cargo build --release

# 创建样例配置（默认 basic 模板）
elephant create

# 创建特定场景模板
cargo run -- create -t remote
cargo run -- create -t aggregation -o my_agg.yaml

# 列出所有可用模板
cargo run -- create --list

# 运行流水线
cargo run -- run pipeline.yaml

# 模拟运行（仅验证配置）
cargo run -- run pipeline.yaml --dry-run

# 查看配置参考
cargo run -- help
```

## 基本用法

```sh
# ── run 命令（v0.7.0 增强）──
elephant run <yaml配置文件>                              # 运行流水线
elephant run <yaml配置文件> --dry-run                    # 仅解析配置，打印步骤概览，不执行
elephant run <yaml配置文件> --log-level debug            # 覆盖日志级别（debug|info|warn|error）
elephant run <yaml配置文件> --log-file pipeline.log       # 日志写入文件
elephant run <yaml配置文件> --resume                     # 断点续跑：跳过已完成步骤
elephant run <yaml配置文件> --no-progress                # 禁用进度条

# ── 其他命令 ──
elephant create                                          # 创建 pipeline.yaml 样例（默认 basic 模板）
elephant create -t <模板>                                 # 创建指定场景模板
elephant create --list                                   # 列出所有可用场景模板
elephant help                                            # 查看 YAML 配置参考
elephant remote add <NAME> ...                           # 添加远程连接（密码加密存储，终端不回显）
elephant remote list                                     # 列出所有远程连接（密码遮蔽显示）
elephant remote show <NAME>                              # 显示连接详情（含加密状态、连接策略）
elephant remote remove <NAME>                            # 删除连接
elephant remote ping <NAME>                              # 测试连接可用性（延迟 + 版本探测）
elephant remote export [--output <FILE>] [--names <N1,N2>]  # 导出配置（密码保持加密）
elephant remote import <FILE> [--force]                  # 导入配置（同名覆盖确认）
```

## 支持的操作类型（16 种）

| # | 操作 | 功能 |
|---|------|------|
| 1 | `read` | 读取 CSV（本地 / 远程 SFTP/FTP / glob 通配符 / 压缩解压）/ MySQL |
| 2 | `collect` | 跨目录收集同名文件合并 / 惰性标记（v0.15.0 支持 `shard_by` 重新分片） |
| 3 | `filter` | 条件筛选（12 种操作符 + AND/OR 逻辑） |
| 4 | `dedup` | 按列去重 |
| 5 | `sample` | 随机取样（按行数或比例） |
| 6 | `sort` | 多列排序 |
| 7 | `group_by` | 分组聚合（12 种聚合函数） |
| 8 | `group_apply` | 分组子 pipeline（对每个分组独立执行操作） |
| 9 | `join` | 表连接（left/inner/outer/cross） |
| 10 | `union` | 纵向合并多数据集（自动去重） |
| 11 | `cast` | 列类型转换 |
| 12 | `with_columns` | 计算列（算术表达式） |
| 13 | `transform` | 列变换（13 种动作，支持多动作管道） |
| 14 | `write` | 输出 CSV（本地 / 远程 / 模板路径）/ MySQL |
| 15 | `rename` | 列重命名 |
| 16 | `fill_null` | 空值填充 |

### 新增特性

- **通配符读取**：`path: "data/*.csv"` + `glob: true`，自动合并多文件；`align_columns: true` 自动对齐不同文件的列
- **压缩解压**：支持 tar / tar.gz / tgz / zip / zstd / tar.zst / gz，解压后自动 glob 读取 CSV
- **跨目录合并（collect）**：遍历多个目录，按文件名匹配合并，添加 `_source_file` 列，配合 `dedup` + `group_apply` 实现去重和按文件名输出
- **文件输出模板**：write 路径支持 `{column}` 和 `{_source_file}` 模板
- **group_apply**：分组子 pipeline，并行处理，容错策略，`{column}` 模板路径
- **远程文件传输**：read/write 支持 SFTP、FTP 协议
- **MySQL 数据源**：支持 MySQL 读取和写入

### v0.7.0 新增特性

- **dry-run 模拟运行**：`--dry-run` 仅解析配置、验证合法性、打印步骤概览
- **多级别日志**：支持 debug / info / warn / error 四级日志；`--log-file` 持久化到文件
- **断点续跑**：`--resume` 通过 checkpoint 文件跳过已完成步骤
- **CLI 参数覆盖**：`--log-level` / `--log-file` 覆盖 YAML 配置
- **进度增强**：每步显示耗时和输出行数

### v0.7.1 新增特性

- **多场景模板**：`create -t <模板>` 预置 7 种场景模板（remote/aggregation/cleaning/multi-task/compression/collect/full）
- **模板列表**：`create --list` 查看所有可用模板
- **自定义路径**：`-o <FILE>` 指定输出路径

### v0.7.2 新增特性

- **路径元数据提取**：read 操作支持从文件路径提取信息作为列
  - `path_columns.add_source_file`: 添加 `_source_file` 列（文件名）
  - `path_columns.add_source_path`: 添加 `_source_path` 列（完整路径）
  - `path_columns.extract`: 正则捕获组提取（如从 `data/2024/01/sales.csv` 提取年份、月份）

### v0.7.3 新增特性

- **无表头列名支持**：`datasets` 中 CSV 无表头时可指定列名
  - `column_names`: 直接指定列名列表
  - 自动从 `schema_inline` 或 `schema` 引用推断列名
  - 列名多于实际列数时自动补 null 列

### v0.7.4 新增特性

- **`with_columns` 常量值支持**：`value` 字段设置常量列（字符串/数字/布尔），与 `expr` 二选一

### v0.7.5 新增特性

- **transform replace 正则支持**：`regex` 参数控制字面量/正则模式

### v0.7.6 新增特性

- **Step 级列过滤**：`input_columns` / `output_columns` 适用于所有操作步骤

### v0.7.7 新增特性

- **正则捕获组索引**：`path_columns.extract[].group` 选择非第一个捕获组

### v0.8.1 新增特性

- **workspace 重构**：拆分为 `elephant-interface`、`elephant-storage`、`elephant-core`、`elephant-cli` 多 crate 架构

### v0.8.2 新增特性

- **独立 ops crate**：`elephant-ops` 共享操作代码，`elephant-context` 提供统一上下文

### v0.8.3 修复

- **union 输入去重**：`input` 与 `inputs` 中的重复别名自动去重，避免同一数据源被重复合并

### v0.8.4 修复

- **编译修复**：补齐 `AiAction`/`RemoteCommands` 派生宏和 `reqwest` 依赖

### v0.8.5 清理

- **编译 warnings 清理**：消除 unused import 和 unused variable

### v0.8.7 修复

- **JSON/XML explode 空值修复**：空字符串和无效 JSON/XML 输入时保留行，不再丢失

### v0.8.x 新增

- **CI/CD**：Gitee CI 流水线支持 Linux / macOS / Windows 三平台构建测试

### v0.15.0 流水线级分片

- **入口一次分片**：read 时按文件大小智能分片（≤1024 Parquet），<128MB 不分片
- **全流水线逐文件执行**：16 算子全部逐文件独立执行，无 shard/merge 开销
- **只读 Parquet**：中间算子只读不改写，出口 write 时合并输出
- **惰性标记**：union/collect 不物化，仅在 write 时真正合并
- **collect 重新分片**：`shard_by` 字段支持按指定列 hash 重新分片
- **算子级并行度**：YAML `threads` 控制同时处理的分片文件数
- **CLI 并发控制**：`--shard-concurrency` 限制同时打开的文件数
- **内存峰值**：所有分片之和 → 最大单个分片

### v0.9.0 重构

- **多 crate workspace 重构**：拆分为 `elephant-interface`（接口）、`elephant-storage`（存储）、`elephant-context`（上下文）、`elephant-ops`（操作）、`elephant-core`（引擎）、`elephant-cli`（命令行）六层架构
- **操作层独立**：`elephant-ops` 共享全部 16 种操作实现，`elephant-core` 和 `elephant-cli` 共用
- **接口抽象**：`elephant-interface` 定义 config / error / types / traits / storage trait，解耦各层
- **存储层重构**：`elephant-storage` 独立管理 CSV/MySQL/SFTP 读写、压缩解压、AES-256-GCM 密码加密


## YAML 顶层结构

```yaml
version: "1.0"
name: "pipeline_name"             # 可选
description: "描述"               # 可选

schemas:                          # 可选：全局类型定义
  my_schema:
    id: "i64"
    name: "str"

datasets:                         # 可选：预声明数据集
  lookup:
    type: "csv"
    path: "data/lookup.csv"
  # 支持通配符 + 压缩
  archive:
    type: "csv"
    path: "data/*.csv.zst"
    compression: "zstd"
    glob: true
    align_columns: true

pipeline:                         # 操作步骤列表（单 pipeline 模式）
  - operation: "read"
    source:
      type: "csv"
      path: "data/input.csv"
    alias: "data"
  # 或简写：引用 datasets 段中预声明的数据集
  - operation: "read"
    dataset: "lookup"
    alias: "lkp"

tasks:                            # 多任务模式（与 pipeline 互斥）
  - name: "task_1"
    pipeline: [...]

execution:                        # 可选：执行配置
  temp_dir: "/ssd/tmp"            # spill-to-disk 临时目录
  low_memory: false
  n_threads: 4
  read_chunk_size: 50000
  use_temp_files: false           # 每步中间结果写入临时文件
```


> elephant 统一使用 Polars Streaming 流式引擎，内存恒定，无需选择执行模式。
> Stateful 算子（group_by/join/dedup/sort/union）自动触发两阶段分片并行：
> `sink_parquet → parallel scan → merge`，详见 [ARCHITECTURE.md](ARCHITECTURE.md)。

## 通配符读取与列对齐

```yaml
# 读取目录下所有 CSV，自动对齐不同文件的列
datasets:
  all_parts:
    type: "csv"
    path: "data/part_*.csv"
    glob: true
    align_columns: true          # part_a 有 A/B/C 列，part_b 有 B/D 列 → 合并为 A/B/C/D

pipeline:
  - operation: "read"
    dataset: "all_parts"
    alias: "merged"
```

## 压缩/归档解压

支持的格式：`tar` / `tar.gz` / `tgz` / `zip` / `zstd` / `tar.zst` / `gz`

```yaml
datasets:
  # 归档：一个 tar.gz 包含多个 CSV
  archive:
    type: "csv"
    path: "data/backup.tar.gz"
    compression: "tar.gz"        # 自动解压 → 收集所有 CSV → 合并

  # 目录下全是 zstd 单文件
  zstd_dir:
    type: "csv"
    path: "/data/logs/*.csv.zst"
    compression: "zstd"          # 解压每个文件 → 收集所有 CSV → 合并
    glob: true

pipeline:
  - operation: "read"
    dataset: "archive"
    alias: "data"
```

## 跨目录合并（collect）

遍历多个目录，按文件名匹配合并，添加 `_source_file` 列。配合 `dedup` + `group_apply` 实现去重和按文件名输出。

```yaml
datasets:
  dir_a:
    type: "csv"
    path: "/data/source_a/*.csv.zst"
    compression: "zstd"
    has_header: true
    align_columns: true
  dir_b:
    type: "csv"
    path: "/data/source_b/*.csv.zst"
    compression: "zstd"
    has_header: true
    align_columns: true

pipeline:
  # 1. 跨目录合并
  - operation: "collect"
    directories: ["dir_a", "dir_b"]
    alias: "merged"

  # 2. 去重
  - operation: "dedup"
    input: "merged"
    subset: ["id"]
    keep: "first"

  # 3. 按来源文件名分文件输出
  - operation: "group_apply"
    input: "deduped"
    group_columns: ["_source_file"]
    pipeline:
      - operation: "write"
        target:
          type: "csv"
          path: "output/{_source_file}"

execution:
  temp_dir: "/ssd/tmp"
  low_memory: true
```

## SFTP/FTP 远程传输

基于 libcurl，编译时静态链接，无运行时依赖。

```sh
elephant remote add myserver \
  --type sftp --host 192.168.1.100 --port 22 \
  --user admin --password secret --path /data --desc "生产环境"

elephant remote list                  # 列出所有连接
```

## MySQL 数据源

```sh
elephant remote add mydb --type mysql --host localhost --port 3306 \
    --user root --password xxx --path mydatabase
```

## 分组子 pipeline（group_apply）

```yaml
- operation: "group_apply"
  input: "sales"
  group_columns: ["category"]
  parallel: true
  pipeline:
    - operation: "sort"
      by: [{ column: "amount", order: "desc" }]
      limit: 3
    - operation: "write"
      target: { type: "csv", path: "output/group_{category}.csv" }
  alias: "top_per_category"
```

## 更多示例

查看 `examples/` 目录下的完整示例：
- `demo_01_filter_sort.yaml` — 基础筛选排序
- `demo_02_group_join.yaml` — 分组聚合 + 表连接
- `demo_03_eager_cast.yaml` — 类型转换
- `demo_04_streaming_union.yaml` — streaming 模式 + 合并
- `demo_05_multi_task.yaml` — 多任务编排
- `demo_06_large_file.yaml` — 大文件优化
- `demo_all_ops.yaml` — 全部 16 种操作
- `demo_collect.yaml` — 跨目录合并 + 去重 + 按文件名输出
- `demo_decompress.yaml` — tar.gz 解压读取
- `demo_glob_align.yaml` — 通配符读取 + 列对齐
- `demo_group_apply.yaml` — 分组子 pipeline
- `demo_read_dataset.yaml` — datasets 预声明
- `demo_sample.yaml` — 按行随机取样
- `demo_sample_frac.yaml` — 按比例随机取样
- `demo_temp_files.yaml` — 临时文件模式
- `demo_no_temp.yaml` — 对照：无临时文件
