//! elephant — YAML 驱动的 CSV 数据处理流水线。
//!
//! 使用方法：
//! ```sh
//! elephant run pipeline.yaml         # 运行流水线
//! elephant create                    # 创建基础样例
//! elephant help                      # 查看 YAML 配置参考
//! ```


#[allow(unused_imports)]
use std::io::Write;
use std::path::PathBuf;

use clap::{Parser, Subcommand};
use elephant_core::{executor, remote, CliRunArgs};

/// YAML_REFERENCE.md 内容编译到二进制中，不依赖外部文档。
const YAML_REFERENCE: &str = include_str!("../../YAML_REFERENCE.md");


const AI_PROMPT_TEMPLATE: &str = r##"你是一个 YAML 配置专家，为 elephant 数据处理流水线生成配置。

## 支持的 16 种操作
read, collect, rename, fill_null, filter, dedup, sort, sample, group_by, group_apply, join, union, cast, with_columns, transform, write

## 关键规则
1. version 固定为 "1.0"
2. pipeline 为步骤数组，每步必须有 operation 字段
3. input 引用上一步的 alias，第一步 read 不需要 input
4. 输出使用 write 操作，路径用 output/xxx.csv
5. execution.mode 用 "lazy"（默认）

## 常见模式

### 筛选+排序+输出
```yaml
pipeline:
  - { operation: "read", source: { type: "csv", path: "data.csv", has_header: true }, alias: "raw" }
  - { operation: "filter", input: "raw", conditions: [{ column: "status", op: "eq", value: "active" }], alias: "filtered" }
  - { operation: "sort", input: "filtered", by: [{ column: "amount", order: "desc" }], alias: "sorted" }
  - { operation: "write", input: "sorted", target: { type: "csv", path: "output/result.csv", has_header: true } }
```

### 分组聚合
```yaml
  - { operation: "group_by", input: "raw", group_columns: ["category"], aggregations: [{ column: "amount", function: "sum", alias: "total" }], alias: "grouped" }
```

### 去重
```yaml
  - { operation: "dedup", input: "raw", subset: ["id"], method: "sort", alias: "unique" }
```

### 空值填充 + 列重命名
```yaml
  - { operation: "fill_null", input: "raw", fill_values: { amount: 0, status: "unknown" }, alias: "filled" }
  - { operation: "rename", input: "filled", rename_map: { old_name: "new_name" }, alias: "renamed" }
```

### 大数据优化
```yaml
  - { operation: "dedup", subset: ["id"], method: "bucket", bucket_count: 256 }
  - { operation: "group_by", group_columns: ["region"], method: "streaming" }
  - { operation: "write", streaming: true }
```

请根据用户需求生成完整的 pipeline.yaml 配置，只输出 YAML。
"##;
const SAMPLE_YAML: &str = r##"# elephant 基础样例配置
# 运行: elephant run pipeline.yaml
version: "1.0"
name: "basic_sample"
description: "基础数据处理流水线样例"

# ── 多任务模式（替换 pipeline 段）──
# tasks:
#   - name: "task_1"
#     enable: true                    # 默认 true，设为 false 跳过执行
#     pipeline: [...]

# ── 可选：全局类型定义 ──
# schemas:
#   my_schema:
#     id: "i64"
#     name: "str"
#     amount: "f64"

# ── 可选：预声明数据集（支持通配符 + 压缩）──
# datasets:
#   lookup:
#     type: "csv"
#     path: "data/lookup.csv"
#   # 通配符读取目录下所有 zstd 压缩的 CSV
#   archive:
#     type: "csv"
#     path: "data/*.csv.zst"
#     compression: "zstd"
#     glob: true
#     align_columns: true             # 不同文件的列自动对齐

pipeline:
  # 步骤 1: 读取 CSV 数据
  - operation: "read"
    source:
      type: "csv"
      path: "data/input.csv"           # 修改为你的数据文件路径
      has_header: true
      separator: ","
      # schema: "my_schema"            # 可选：引用全局 schema
    alias: "src"
  # 或引用预声明数据集：
  # - operation: "read"
  #   dataset: "lookup"
  #   alias: "lkp"

  # 步骤 2: 条件筛选
  - operation: "filter"
    input: "src"
    logic: "and"
    conditions:
      - column: "amount"
        op: "gt"                       # eq|neq|gt|gte|lt|lte|between|isin|contains|startswith|endswith|regex
        value: 0

  # 步骤 3: 排序
  - operation: "sort"
    by:
      - column: "amount"
        order: "desc"                  # asc | desc
    limit: 100
    alias: "sorted"

  # 步骤 4: 输出
  - operation: "write"
    input: "sorted"
    target:
      type: "csv"
      path: "output/result.csv"

# ── 更多操作示例 ──
#   # 去重
#   - operation: "dedup"
#     subset: ["email"]
#     keep: "first"
#
#   # 随机取样
#   - operation: "sample"
#     n: 100                           # 或 fraction: 0.1
#     seed: 42
#
#   # 分组聚合
#   - operation: "group_by"
#     group_columns: ["category"]
#     aggregations:
#       - { column: "amount", function: "sum", alias: "total" }
#     alias: "grouped"
#
#   # 分组子 pipeline（write 路径支持 {column} 模板）
#   - operation: "group_apply"
#     input: "src"
#     group_columns: ["category"]
#     pipeline:
#       - operation: "sort"
#         by: [{ column: "amount", order: "desc" }]
#         limit: 3
#       - operation: "write"
#         target: { type: "csv", path: "output/group_{category}.csv" }
#     alias: "top"
#
#   # 表连接
#   - operation: "join"
#     how: "left"
#     on: ["category"]
#     right: { dataset: "lookup" }
#
#   # 跨目录合并（collect）→ 去重 → 按文件名输出
#   # datasets:
#   #   dir_a:
#   #     type: "csv"
#   #     path: "/data/dir_a/*.csv.zst"
#   #     compression: "zstd"
#   #     has_header: true
#   #     align_columns: true
#   #   dir_b:
#   #     type: "csv"
#   #     path: "/data/dir_b/*.csv.zst"
#   #     compression: "zstd"
#   #     has_header: true
#   #     align_columns: true
#   #
#   # - operation: "collect"
#   #   directories: ["dir_a", "dir_b"]
#   #   alias: "merged"
#   # - operation: "dedup"
#   #   input: "merged"
#   #   subset: ["id"]
#   #   keep: "first"
#   # - operation: "group_apply"
#   #   input: "deduped"
#   #   group_columns: ["_source_file"]
#   #   pipeline:
#   #     - operation: "write"
#   #       target: { type: "csv", path: "output/{_source_file}" }
#
#   # 计算列
#   - operation: "with_columns"
#     expressions:
#       - { alias: "total", expr: "price * quantity" }
#
#   # 列变换
#   - operation: "transform"
#     transforms:
#       - { column: "name", action: "uppercase" }
#
#   # 远程读取（需先配置 remote）
#   # - operation: "read"
#   #   source:
#   #     type: "csv"
#   #     remote: "myserver"
#   #     remote_path: "/data/input.csv"
#   #   alias: "remote"
#
#   # MySQL 读取（需先配置 remote）
#   # elephant remote add mydb --type mysql --host localhost --port 3306 --user root --path mydb
#   # - operation: "read"
#   #   source:
#   #     type: "mysql"
#   #     remote: "mydb"
#   #     path: "users"                   # 表名 → SELECT * FROM users
#   #   alias: "mysql_data"

# ── 可选：执行配置 ──
# execution:
#   mode: "lazy"                       # lazy | eager | streaming
#   temp_dir: "/ssd/tmp"               # 大数据集 spill-to-disk 目录
#   low_memory: false
#   n_threads: 4
#   read_chunk_size: 50000
#   use_temp_files: false              # 每步写临时文件减少内存

# ── 查看完整文档: elephant help
"##;

// ── 场景模板 (v0.7.1) ──

const TEMPLATE_REMOTE: &str = r##"# elephant 远程数据源读写模板
# 运行: elephant run pipeline.yaml
# 说明: 演示 SFTP/FTP 远程读取和远程写入
# 前提: 先配置远程连接 — elephant remote add myserver ...
version: "1.0"
name: "remote_read_write"
description: "远程数据源读写示例"

# ── 数据集定义 ──
# datasets:
#   remote_data:
#     type: "csv"
#     remote: "myserver"               # 引用 remote add 配置的连接名
#     remote_path: "/data/input.csv"
#     has_header: true

pipeline:
  # 步骤 1: 本地 CSV 读取（替换为远程读取时可改为引用 remote_data）
  - operation: "read"
    source:
      type: "csv"
      path: "data/input.csv"
      has_header: true
    alias: "src"

  # 步骤 2: 筛选
  - operation: "filter"
    input: "src"
    logic: "and"
    conditions:
      - column: "amount"
        op: "gt"
        value: 0

  # 步骤 3: 输出到本地
  - operation: "write"
    input: "filtered"
    target:
      type: "csv"
      path: "output/remote_demo_result.csv"

  # ── 远程写入示例（取消注释启用）──
  # - operation: "write"
  #   input: "filtered"
  #   target:
  #     type: "csv"
  #     remote: "myserver"             # 目标远程连接
  #     path: "/output/result.csv"     # 远程路径

# ── MySQL 读写示例 ──
# 前提: elephant remote add mydb --type mysql --host localhost --port 3306 --user root --path mydb
# datasets:
#   mysql_users:
#     type: "mysql"
#     remote: "mydb"
#     path: "users"                     # 表名 → SELECT * FROM users
#     has_header: true
"##;

const TEMPLATE_AGGREGATION: &str = r##"# elephant 分组聚合模板
# 运行: elephant run pipeline.yaml
version: "1.0"
name: "aggregation_demo"
description: "分组聚合 + 多聚合函数示例"

pipeline:
  # 步骤 1: 读取数据
  - operation: "read"
    source:
      type: "csv"
      path: "data/sales.csv"
      has_header: true
    alias: "sales"

  # 步骤 2: 分组聚合 — 多种聚合函数
  - operation: "group_by"
    input: "sales"
    group_columns: ["category", "region"]    # 多列分组
    aggregations:
      - { column: "amount", function: "sum", alias: "total_amount" }
      - { column: "amount", function: "mean", alias: "avg_amount" }
      - { column: "amount", function: "min", alias: "min_amount" }
      - { column: "amount", function: "max", alias: "max_amount" }
      - { column: "id", function: "count", alias: "order_count" }
      - { column: "amount", function: "std", alias: "std_amount" }
      - { column: "amount", function: "median", alias: "median_amount" }
    alias: "aggregated"

  # 步骤 3: 排序输出
  - operation: "sort"
    input: "aggregated"
    by:
      - { column: "total_amount", order: "desc" }
    alias: "sorted"

  # 步骤 4: 输出
  - operation: "write"
    input: "sorted"
    target:
      type: "csv"
      path: "output/aggregation_result.csv"

# ── 支持的聚合函数 ──
# sum | mean | min | max | count | first | last | std | var | n_unique | median | quantile
"##;

const TEMPLATE_CLEANING: &str = r##"# elephant 数据清洗模板
# 运行: elephant run pipeline.yaml
version: "1.0"
name: "data_cleaning"
description: "数据清洗管道：筛选 + 变换 + 去重 + 类型转换"

pipeline:
  # 步骤 1: 读取数据
  - operation: "read"
    source:
      type: "csv"
      path: "data/input.csv"
      has_header: true
    alias: "raw"

  # 步骤 2: 条件筛选（支持 12 种操作符）
  - operation: "filter"
    input: "raw"
    logic: "and"
    conditions:
      - { column: "amount", op: "gt", value: 0 }        # 大于 0
      - { column: "status", op: "neq", value: "cancelled" } # 排除已取消
      - { column: "email", op: "contains", value: "@" } # 包含 @
    alias: "valid"

  # 步骤 3: 列变换（多动作管道）
  - operation: "transform"
    input: "valid"
    transforms:
      # 大写转换
      - { column: "name", action: "uppercase" }
      # 去空格
      - { column: "email", action: "trim" }
      # 字符串替换
      - { column: "phone", action: "replace", args: { pattern: "-", replacement: "" } }
      # MD5 哈希
      - { column: "email", action: "md5", alias: "email_hash" }
      # 条件判断
      - column: "level"
        action: "if_else"
        condition: { column: "amount", op: "gt", value: 1000 }
        then_value: "VIP"
        else_value: "普通"
    alias: "cleaned"

  # 步骤 4: 去重
  - operation: "dedup"
    input: "cleaned"
    subset: ["email_hash"]             # 按邮箱哈希去重
    keep: "first"
    alias: "unique"

  # 步骤 5: 类型转换
  - operation: "cast"
    input: "unique"
    columns:
      amount: "f64"
      id: "i64"
    strict: false

  # 步骤 6: 输出
  - operation: "write"
    input: "casted"
    target:
      type: "csv"
      path: "output/cleaned_result.csv"
    select_columns: ["id", "name", "email_hash", "amount", "level"]  # 选择性输出

# ── filter 支持的操作符 ──
# eq | neq | gt | gte | lt | lte | between | isin | contains | startswith | endswith | regex
# ── transform 支持的动作 ──
# md5 | sha256 | uppercase | lowercase | trim | replace | substring | concat | if_else | switch
"##;

const TEMPLATE_MULTI_TASK: &str = r##"# elephant 多任务编排模板
# 运行: elephant run pipeline.yaml
# 说明: 两个任务顺序执行，任务间可引用输出
version: "1.0"
name: "multi_task_demo"
description: "多任务编排示例"

# ── 全局数据集（任务间共享）──
datasets:
  lookup:
    type: "csv"
    path: "data/categories.csv"
    has_header: true

tasks:
  # ── 任务 1: 数据处理 ──
  - name: "process_data"
    description: "读取、筛选、聚合"
    enable: true
    pipeline:
      - operation: "read"
        source: { type: "csv", path: "data/sales.csv", has_header: true }
        alias: "raw"

      - operation: "filter"
        input: "raw"
        conditions:
          - { column: "amount", op: "gt", value: 10 }
        alias: "valid"

      - operation: "group_by"
        input: "valid"
        group_columns: ["category"]
        aggregations:
          - { column: "amount", function: "sum", alias: "total" }
        alias: "grouped"

      - operation: "write"
        input: "grouped"
        target: { type: "csv", path: "output/task1_result.csv" }

  # ── 任务 2: 关联增强 ──
  - name: "enhance_data"
    description: "关联 lookup 表，添加分类名称"
    enable: true
    pipeline:
      # 引用任务 1 的输出: process_data:grouped
      - operation: "join"
        left: "process_data:grouped"
        right: { dataset: "lookup" }
        how: "left"
        on: ["category"]
        suffix: "_lookup"
        alias: "enriched"

      - operation: "sort"
        input: "enriched"
        by: [{ column: "total", order: "desc" }]

      - operation: "write"
        input: "sorted"
        target: { type: "csv", path: "output/task2_result.csv" }

# ── 跨任务引用语法: task_name:dataset_name ──
"##;

const TEMPLATE_COMPRESSION: &str = r##"# elephant 压缩解压模板
# 运行: elephant run pipeline.yaml
# 说明: 演示 tar / zip / zstd / gz 压缩文件的自动解压读取
version: "1.0"
name: "compression_demo"
description: "压缩文件自动解压读取示例"

datasets:
  # ZIP 归档（自动解压后 glob 读取其中所有 CSV）
  zip_archive:
    type: "csv"
    path: "data/archive.zip"
    compression: "zip"
    has_header: true
    glob: true                       # 读取解压后所有 CSV 文件
    align_columns: true              # 不同文件列自动对齐

  # Zstandard 压缩
  zst_data:
    type: "csv"
    path: "data/*.csv.zst"
    compression: "zstd"
    has_header: true
    glob: true

  # tar.gz 归档
  tar_data:
    type: "csv"
    path: "data/bundle.tar.gz"
    compression: "tar.gz"            # 也支持 tgz
    has_header: true
    glob: true

pipeline:
  # 从压缩归档读取
  - operation: "read"
    dataset: "zip_archive"
    alias: "data"

  # 筛选处理
  - operation: "filter"
    input: "data"
    conditions:
      - { column: "amount", op: "gt", value: 0 }

  # 输出去重结果
  - operation: "dedup"
    input: "filtered"
    subset: ["id"]
    keep: "first"

  - operation: "write"
    input: "deduped"
    target: { type: "csv", path: "output/decompressed_result.csv" }

# ── 支持的压缩格式 ──
# zip | tar | tar.gz | tgz | zstd | tar.zst | gz
"##;

const TEMPLATE_COLLECT: &str = r##"# elephant 跨目录合并模板
# 运行: elephant run pipeline.yaml
# 说明: 从多个目录收集同名文件合并，去重后按来源文件名分组输出
version: "1.0"
name: "collect_demo"
description: "跨目录收集合并 + 去重 + 按文件输出"

# ── 预声明两个目录的数据集 ──
datasets:
  dir_a:
    type: "csv"
    path: "tests/fixtures/dir_a/*.csv.zst"
    compression: "zstd"
    has_header: true
    align_columns: true

  dir_b:
    type: "csv"
    path: "tests/fixtures/dir_b/*.csv.zst"
    compression: "zstd"
    has_header: true
    align_columns: true

pipeline:
  # 步骤 1: 跨目录合并（按文件名匹配，添加 _source_file 列）
  - operation: "collect"
    directories: ["dir_a", "dir_b"]
    add_source_column: true
    alias: "merged"

  # 步骤 2: 去重
  - operation: "dedup"
    input: "merged"
    subset: ["id"]
    keep: "first"
    alias: "deduped"

  # 步骤 3: 按来源文件分组输出
  - operation: "group_apply"
    input: "deduped"
    group_columns: ["_source_file"]
    pipeline:
      - operation: "sort"
        by: [{ column: "id", order: "asc" }]
      - operation: "write"
        target: { type: "csv", path: "output/{_source_file}" }
    alias: "outputs"

# ── 路径模板支持 ──
# {column} — 用分组列的值替换
# {_source_file} — 用来源文件名替换
"##;


const TEMPLATE_DEDUP: &str = r##"# elephant 大数据去重模板
# 三模式: direct(小数据) / sort(中数据) / bucket(100G级)
version: "1.0"
name: "dedup_demo"

pipeline:
  - operation: "read"
    source:
      type: "csv"
      path: "data/large.csv"
      has_header: true
    alias: "raw"

  # bucket 模式: 分桶去重，内存安全
  - operation: "dedup"
    input: "raw"
    subset: ["user_id"]
    method: "bucket"
    bucket_count: 256
    alias: "deduped"

  - operation: "write"
    input: "deduped"
    streaming: true
    target:
      type: "csv"
      path: "output/deduped.csv"
      has_header: true

execution:
  mode: "lazy"
"##;

const TEMPLATE_GROUP_BIGDATA: &str = r##"# elephant 大数据分组聚合模板
# 流式聚合 + 分桶 group_apply
version: "1.0"
name: "group_bigdata"

pipeline:
  - operation: "read"
    source:
      type: "csv"
      path: "data/large.csv"
      has_header: true
    alias: "raw"

  # streaming 模式: 逐块聚合，内存恒定
  - operation: "group_by"
    input: "raw"
    group_columns: ["region"]
    method: "streaming"
    aggregations:
      - { column: "amount", function: "sum", alias: "total" }
      - { column: "amount", function: "mean", alias: "avg" }
    alias: "grouped"

  - operation: "sort"
    input: "grouped"
    by:
      - { column: "total", order: "desc" }
    limit: 100
    alias: "sorted"

  - operation: "write"
    input: "sorted"
    target:
      type: "csv"
      path: "output/result.csv"
      has_header: true

execution:
  mode: "lazy"
"##;

const TEMPLATE_FULL: &str = r##"# elephant 全功能模板（16 种操作全覆盖）
# 运行: elephant run pipeline.yaml
# 注意: 需要修改数据路径指向实际文件
version: "1.0"
name: "full_demo"
description: "14 种操作类型全覆盖示例"

schemas:
  sales_schema:
    id: "i64"
    category: "str"
    amount: "f64"
    date: "date"

datasets:
  lookup:
    type: "csv"
    path: "data/categories.csv"

pipeline:
  # 1. read — 读取 CSV（可指定 schema）
  - operation: "read"
    source:
      type: "csv"
      path: "data/sales.csv"
      has_header: true
      schema_ref: "sales_schema"
    alias: "src"

  # 2. filter — 条件筛选
  - operation: "filter"
    input: "src"
    logic: "and"
    conditions:
      - { column: "amount", op: "gt", value: 0 }
    alias: "valid"

  # 3. dedup — 去重
  - operation: "dedup"
    input: "valid"
    subset: ["id"]
    keep: "first"
    alias: "unique"

  # 4. sample — 随机取样
  - operation: "sample"
    input: "unique"
    n: 100
    seed: 42
    alias: "sampled"

  # 5. sort — 排序
  - operation: "sort"
    input: "sampled"
    by:
      - { column: "amount", order: "desc" }
    limit: 50
    alias: "sorted"

  # 6. group_by — 分组聚合
  - operation: "group_by"
    input: "sorted"
    group_columns: ["category"]
    aggregations:
      - { column: "amount", function: "sum", alias: "total" }
      - { column: "id", function: "count", alias: "cnt" }
    alias: "grouped"

  # 7. join — 表连接
  - operation: "join"
    input: "grouped"
    right: { dataset: "lookup" }
    how: "left"
    on: ["category"]
    suffix: "_lkp"
    alias: "joined"

  # 8. with_columns — 计算列
  - operation: "with_columns"
    input: "joined"
    expressions:
      - { alias: "avg_amount", expr: "total / cnt" }
    alias: "computed"

  # 9. cast — 类型转换
  - operation: "cast"
    input: "computed"
    columns:
      avg_amount: "f64"
    alias: "typed"

  # 10. transform — 列变换
  - operation: "transform"
    input: "typed"
    transforms:
      - { column: "category", action: "uppercase" }
    alias: "transformed"

  # 11. union — 纵向合并（需要另一个数据集）
  # - operation: "union"
  #   input: "transformed"
  #   with: { dataset: "another_data" }
  #   alias: "merged"

  # 12. collect — 跨目录合并
  # - operation: "collect"
  #   directories: ["dir_a", "dir_b"]
  #   alias: "collected"

  # 13. group_apply — 分组子 pipeline
  # - operation: "group_apply"
  #   input: "transformed"
  #   group_columns: ["category"]
  #   pipeline:
  #     - operation: "sort"
  #       by: [{ column: "amount", order: "desc" }]
  #       limit: 3
  #     - operation: "write"
  #       target: { type: "csv", path: "output/group_{category}.csv" }

  # 14. write — 输出
  - operation: "write"
    input: "transformed"
    target:
      type: "csv"
      path: "output/full_demo_result.csv"
    select_columns: ["category", "total", "cnt", "avg_amount"]
    output_types:
      avg_amount: "f64"

execution:
  mode: "lazy"
  log_level: "info"
"##;

#[derive(Parser)]
#[command(name = "elephant")]
#[command(version = "0.8.2")]
#[command(
    about = "YAML 驱动的 CSV 数据处理流水线",
    long_about = "基于 Rust + Polars 的声明式数据管道工具。支持 16 种操作，多任务编排，远程 SFTP/FTP/MySQL 读写，压缩解压，断点续跑，dry-run 模拟运行。"
)]
#[command(disable_help_subcommand = true)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// 运行 YAML 流水线配置文件
    ///
    /// 支持 dry-run、断点续跑、多级别日志、CLI 参数覆盖等增强功能。
    Run {
        /// YAML 配置文件路径
        #[arg(value_name = "YAML_FILE")]
        yaml_file: PathBuf,

        /// 仅解析配置不执行任务
        #[arg(long, help = "仅解析配置，验证合法性并打印步骤概览，不实际执行")]
        dry_run: bool,

        /// 执行模式（覆盖 YAML 中的 execution.mode）
        #[arg(long, value_name = "MODE", help = "执行模式: lazy | eager | streaming")]
        mode: Option<String>,

        /// 日志级别（覆盖 YAML 中的 execution.log_level）
        #[arg(long, value_name = "LEVEL", help = "日志级别: debug | info | warn | error")]
        log_level: Option<String>,

        /// 日志文件路径（覆盖 YAML 中的 execution.log_file）
        #[arg(long, value_name = "PATH", help = "日志文件路径")]
        log_file: Option<String>,

        /// 断点续跑：跳过已完成步骤
        #[arg(long, help = "断点续跑模式，跳过上次已完成的步骤")]
        resume: bool,

        /// 禁用进度条
        #[arg(long, help = "禁用可视化进度条")]
        no_progress: bool,
    },
    /// 创建 YAML 配置文件（支持多场景模板）
    Create {
        /// 输出文件路径
        #[arg(short, long, default_value = "pipeline.yaml")]
        output: PathBuf,

        /// 场景模板名称
        #[arg(short = 't', long, default_value = "basic", help = "场景模板: basic | remote | aggregation | cleaning | multi-task | compression | collect | full")]
        template: String,

        /// 列出所有可用模板
        #[arg(long, help = "列出所有可用场景模板")]
        list: bool,
    },
    /// 显示 YAML 配置参考文档（编译内置，无需外部文件）
    Help,
    /// AI 辅助生成 YAML 配置
    #[command(subcommand)]
    Ai(AiAction),
    /// 管理 SFTP/FTP/MySQL 远程连接
    #[command(subcommand)]
    Remote(RemoteCommands),
}

#[derive(Subcommand)]
enum AiAction {
    /// 输出标准 prompt 模板（复制给大模型使用）
    Prompt,
    /// 根据描述调用 API 生成 YAML
    Generate {
        /// 需求描述
        description: String,
        /// API 地址（OpenAI 兼容）
        #[arg(long, default_value = "https://api.openai.com/v1/chat/completions")]
        api_url: String,
        /// API Key
        #[arg(long)]
        api_key: String,
        /// 模型名称
        #[arg(long, default_value = "gpt-4o-mini")]
        model: String,
    },
}

#[derive(Subcommand)]
enum RemoteCommands {
    /// 添加远程连接（SFTP / FTP / MySQL）
    Add {
        /// 连接名称
        name: String,
        /// 连接类型: sftp | ftp | mysql
        #[arg(long = "type", default_value = "sftp")]
        remote_type: String,
        /// 主机地址
        #[arg(long)]
        host: Option<String>,
        /// 端口号
        #[arg(long)]
        port: Option<u16>,
        /// 用户名
        #[arg(long)]
        user: Option<String>,
        /// 密码（不在终端回显）
        #[arg(long)]
        password: Option<String>,
        /// 默认路径（MySQL 为 database）
        #[arg(long)]
        path: Option<String>,
        /// 连接描述
        #[arg(long)]
        desc: Option<String>,
        /// 连接超时（秒），默认 30
        #[arg(long = "connect-timeout")]
        connect_timeout: Option<u64>,
        /// 读写超时（秒），默认 60
        #[arg(long = "read-timeout")]
        read_timeout: Option<u64>,
        /// 最大重试次数，默认 3
        #[arg(long = "max-retries")]
        max_retries: Option<u32>,
        /// 重试间隔（秒），默认 2
        #[arg(long = "retry-delay")]
        retry_delay: Option<u64>,
        /// 开启容错模式（连接失败时返回空结果而非中止）
        #[arg(long = "fault-tolerant")]
        fault_tolerant: bool,
    },
    /// 列出所有远程连接（密码遮蔽显示）
    List,
    /// 显示远程连接详情（含加密状态、连接策略）
    Show {
        /// 连接名称
        name: String,
    },
    /// 删除远程连接
    Remove {
        /// 连接名称
        name: String,
    },
    /// 测试远程连接可用性（延迟 + 版本探测）
    Ping {
        /// 连接名称
        name: String,
    },
    /// 导出远程连接配置（密码保持加密）
    Export {
        /// 输出文件路径（不指定则输出到 stdout）
        #[arg(short, long)]
        output: Option<String>,
        /// 要导出的连接名称（逗号分隔，不指定则导出全部）
        #[arg(short, long, value_delimiter = ',')]
        names: Option<Vec<String>>,
    },
    /// 导入远程连接配置（同名覆盖确认）
    Import {
        /// 导入文件路径
        file: String,
        /// 跳过覆盖确认
        #[arg(long)]
        force: bool,
    },
}


/// AI 生成 YAML（调用 OpenAI 兼容 API）。
fn ai_generate(description: &str, api_url: &str, api_key: &str, model: &str) {
    use std::io::Write;
    let body = serde_json::json!({
        "model": model,
        "messages": [
            {"role": "system", "content": AI_PROMPT_TEMPLATE},
            {"role": "user", "content": format!("生成 pipeline.yaml: {}", description)}
        ],
        "temperature": 0.3
    });
    
    let client = reqwest::blocking::Client::new();
    match client.post(api_url)
        .header("Authorization", format!("Bearer {}", api_key))
        .json(&body)
        .send()
    {
        Ok(resp) => {
            if let Ok(json) = resp.json::<serde_json::Value>() {
                if let Some(content) = json["choices"][0]["message"]["content"].as_str() {
                    // 提取 YAML 代码块
                    let yaml = if content.contains("```yaml") {
                        content.split("```yaml").nth(1)
                            .and_then(|s| s.split("```").next())
                            .unwrap_or(content)
                    } else {
                        content
                    };
                    println!("{}", yaml.trim());
                }
            }
        }
        Err(e) => eprintln!("API 调用失败: {}", e),
    }
}

/// 根据模板名称返回 YAML 内容。
fn get_template(name: &str) -> Option<&'static str> {
    match name {
        "basic" => Some(SAMPLE_YAML),
        "remote" => Some(TEMPLATE_REMOTE),
        "aggregation" => Some(TEMPLATE_AGGREGATION),
        "cleaning" => Some(TEMPLATE_CLEANING),
        "multi-task" | "multitask" => Some(TEMPLATE_MULTI_TASK),
        "compression" => Some(TEMPLATE_COMPRESSION),
        "collect" => Some(TEMPLATE_COLLECT),
        "full" => Some(TEMPLATE_FULL),
        "dedup" => Some(TEMPLATE_DEDUP),
        "group-bigdata" | "bigdata" => Some(TEMPLATE_GROUP_BIGDATA),
        _ => None,
    }
}

/// 模板列表描述。
const TEMPLATE_LIST: &str = "\
可用场景模板:
  basic         基础数据处理管道（默认）
  remote        远程数据源读写（SFTP/FTP/MySQL）
  aggregation   分组聚合（多聚合函数）
  cleaning      数据清洗（筛选 + 变换 + 去重 + 类型转换）
  multi-task    多任务编排（任务间引用输出）
  compression   压缩解压读取（tar/zip/zstd/gz）
  collect       跨目录收集合并（去重 + 按文件输出）
  dedup         大数据去重（三模式）
  group-bigdata 大数据分组聚合（流式）
  full          全功能模板（14 种操作全覆盖）

用法:
  elephant create                           # 生成默认 basic 模板
  elephant create -t remote                 # 生成远程数据源模板
  elephant create -t aggregation -o agg.yaml  # 指定模板和输出路径
  elephant create --list                    # 显示此列表
";

fn main() {
    std::panic::set_hook(Box::new(|info| {
        let msg = if let Some(s) = info.payload().downcast_ref::<&str>() {
            s.to_string()
        } else if let Some(s) = info.payload().downcast_ref::<String>() {
            s.clone()
        } else {
            "未知错误".into()
        };
        eprintln!("✗ 程序异常退出: {}", msg);
        if let Some(loc) = info.location() {
            eprintln!("   位置: {}:{}", loc.file(), loc.line());
        }
    }));

    let cli = Cli::parse();

    match cli.command {
        Commands::Run {
            yaml_file,
            dry_run,
            mode,
            log_level,
            log_file,
            resume,
            no_progress,
        } => {
            let cli_args = CliRunArgs {
                dry_run,
                mode,
                log_level,
                log_file,
                resume,
                no_progress,
            };
            match executor::run_pipeline(&yaml_file, &cli_args) {
                Ok(()) => {
                    eprintln!("✓ 成功完成");
                }
                Err(e) => {
                    eprintln!("✗ 执行失败: {e}");
                    if let Some(src) = std::error::Error::source(&e) {
                        eprintln!("  原因: {src}");
                    }
                    std::process::exit(1);
                }
            }
        }
        Commands::Ai(action) => match action {
                AiAction::Prompt => {
                    println!("{}", AI_PROMPT_TEMPLATE);
                }
                AiAction::Generate { description, api_url, api_key, model } => {
                    ai_generate(&description, &api_url, &api_key, &model);
                }
            },
            Commands::Create {
            output,
            template,
            list,
        } => {
            // --list 列出模板
            if list {
                println!("{TEMPLATE_LIST}");
                return;
            }

            // 根据模板名获取内容
            let content = match get_template(&template) {
                Some(c) => c,
                None => {
                    eprintln!("✗ 未知模板: '{}'", template);
                    eprintln!("  提示: 使用 --list 查看所有可用模板");
                    std::process::exit(1);
                }
            };

            match std::fs::File::create(&output) {
                Ok(mut f) => {
                    if let Err(e) = f.write_all(content.as_bytes()) {
                        eprintln!("✗ 写入失败: {e}");
                        std::process::exit(1);
                    }
                    eprintln!("✓ 配置已创建 (模板: {template}): {}", output.display());
                    eprintln!("  编辑文件后运行: elephant run {}", output.display());
                }
                Err(e) => {
                    eprintln!("✗ 创建文件失败: {e}");
                    std::process::exit(1);
                }
            }
        }
        Commands::Help => {
            println!("{YAML_REFERENCE}");
        }
        Commands::Remote(sub) => match sub {
            RemoteCommands::Add {
                name,
                remote_type,
                host,
                port,
                user,
                password,
                path,
                desc,
                connect_timeout,
                read_timeout,
                max_retries,
                retry_delay,
                fault_tolerant,
            } => remote::handle_add(
                &name,
                &remote_type,
                host.as_deref(),
                port,
                user.as_deref(),
                password.as_deref(),
                path.as_deref(),
                desc.as_deref(),
                connect_timeout,
                read_timeout,
                max_retries,
                retry_delay,
                fault_tolerant,
            ),
            RemoteCommands::List => remote::handle_list(),
            RemoteCommands::Show { name } => remote::handle_show(&name),
            RemoteCommands::Remove { name } => remote::handle_remove(&name),
            RemoteCommands::Ping { name } => remote::handle_ping(&name),
            RemoteCommands::Export { output, names } => {
                remote::handle_export(output.as_deref(), names.as_deref())
            }
            RemoteCommands::Import { file, force } => remote::handle_import(&file, force),
        },
    }
}
