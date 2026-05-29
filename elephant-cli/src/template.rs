//! YAML pipeline config templates.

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

  # 步骤 2: 条件筛选（支持 input_columns 列裁剪）
  - operation: "filter"
    input: "src"
    logic: "and"
    input_columns: ["category", "amount"]  # 只读需要的列，其余丢弃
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

  # 步骤 4: 输出（支持 input_columns 输出列筛选）
  - operation: "write"
    input: "sorted"
    target:
      type: "csv"
      path: "output/result.csv"
    input_columns: ["category", "amount"]  # 只输出需要的列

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
#   # 表连接（支持配对优化：双方同 shard_key 自动逐对 join）
#   - operation: "join"
#     how: "left"
#     on: ["category"]
#     right: { dataset: "lookup" }
#     suffix: "_right"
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
#   # 计算列（支持 +-*/ 和字符串拼接）
#   - operation: "with_columns"
#     expressions:
#       - { alias: "total", expression: "price * quantity" }
#       - { alias: "neg", expression: "-amount" }              # 一元负号
#       - { alias: "label", expression: 'col_a + "_suffix"' }  # 字符串拼接
#
#   # 列变换（15 种动作）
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
#   workspace: "./.workspace"            # 工作区目录（存中间 Parquet 分片）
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
    input_columns: ["id", "name", "email_hash", "amount", "level"]  # 输入列筛选

# ── filter 支持的操作符 ──
# eq | neq | gt | gte | lt | lte | between | isin | contains | startswith | endswith | regex
# ── transform 支持的动作 ──
# md5 | sha256 | uppercase | lowercase | trim | replace | substring | concat | if_else | switch | format | split | regex_extract | explode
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
description: "16 种操作类型全覆盖示例"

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

  # 12. collect — 跨目录合并 / 惰性标记 / 重新分片
  # - operation: "collect"
  #   directories: ["dir_a", "dir_b"]     # 跨目录合并模式
  #   shard_by: ["region", "category"]     # 重新分片模式（按字段 hash）
  #   # 不配置 shard_by: 惰性标记，不物化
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
    input_columns: ["category", "total", "cnt", "avg_amount"]
    output_types:
      avg_amount: "f64"

execution:
  mode: "lazy"
  log_level: "info"
"##;

/// 根据模板名称返回 YAML 内容。
pub fn get_template(name: &str) -> Option<&'static str> {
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
pub const TEMPLATE_LIST: &str = "\
可用场景模板:
  basic         基础数据处理管道（默认）
  remote        远程数据源读写（SFTP/FTP）
  aggregation   分组聚合（多聚合函数）
  cleaning      数据清洗（筛选 + 变换 + 去重 + 类型转换）
  multi-task    多任务编排（任务间引用输出）
  compression   压缩解压读取（tar/zip/zstd/gz）
  collect       跨目录收集合并 / 惰性标记 / shard_by 重新分片
  dedup         大数据去重（三模式）
  group-bigdata 大数据分组聚合（流式）
  full          全功能模板（16 种操作全覆盖）

用法:
  elephant create                           # 生成默认 basic 模板
  elephant create -t remote                 # 生成远程数据源模板
  elephant create -t aggregation -o agg.yaml  # 指定模板和输出路径
  elephant create --list                    # 显示此列表
";

