# YAML 配置详解

## 顶层结构

```yaml
version: "1.0"                    # 必填，语义版本（固定 1.0）
name: "pipeline_name"             # 可选，流水线名称
description: "描述"               # 可选，描述文本

schemas:                          # 可选，全局类型定义
  my_schema:
    id: "i64"
    name: "str"

datasets:                         # 可选，预声明数据集（全局可用）
  lookup:
    type: "csv"
    path: "data/lookup.csv"
    schema: "my_schema"           # 引用全局 schema
    has_header: true
    separator: ","

pipeline:                         # 单 pipeline（与 tasks 互斥）
  - operation: "read"
    ...

tasks:                            # 多任务模式（与 pipeline 互斥）
  - name: "task_1"
    pipeline: [...]

execution:                        # 可选，执行配置
  mode: "lazy"                    # lazy | eager | streaming
  temp_dir: "/ssd/polars_tmp"     # spill-to-disk 路径
  low_memory: false               # 低内存模式
  n_threads: 4                    # 并行线程数
  read_chunk_size: 50000          # 读取块大小
  log_file: "pipeline.log"        # 日志文件
  log_level: "info"               # debug | info | warn
  use_temp_files: false           # 每步中间结果写临时文件减少内存
```

## 字段速查

### SourceDef（数据源）

| 字段 | 类型 | 默认 | 说明 |
|------|------|------|------|
| `type` | str | 必填 | `"csv"` |
| `path` | str | 必填 | 文件路径 |
| `has_header` | bool | `true` | 是否有表头 |
| `separator` | str | `","` | 分隔符 |
| `schema` | map | — | 内联类型：`列名: 类型` |
| `schema_ref` | str | — | 引用全局 schema 名 |
| `column_names` | [str] | — | 无表头时手动指定列名 |

### ConditionRule（筛选条件）

| 字段 | 类型 | 说明 |
|------|------|------|
| `column` | str | 列名 |
| `op` | str | `eq` `neq` `gt` `gte` `lt` `lte` `between` `isin` `contains` `startswith` `endswith` `regex` |
| `value` | any | 比较值 |

### TargetDef（输出目标）

| 字段 | 类型 | 默认 | 说明 |
|------|------|------|------|
| `type` | str | `"csv"` | `"csv"` / `"bash"` |
| `path` | str | 必填 | 输出路径。子 pipeline 中支持 `{column}` 模板替换分组值 |
| `has_header` | bool | `true` | 是否写表头 |
| `separator` | str | `","` | 分隔符 |
| `command` | str | — | bash 脚本路径 |
| `args` | [str] | — | bash 参数 |
| `confirm` | bool | `true` | 执行前确认 |

> **模板路径说明：** 在 `group_apply` 子 pipeline 中，`path` 可使用 `{分组列名}` 语法。
> 例如 `"output/group_{category}.csv"`，运行时 `{category}` 自动替换为当前分组的 category 值。
> 外层 pipeline（非子 pipeline）中 `{column}` 原样保留，不做替换。

### TransformAction（变换动作）

| 动作 | 参数 | 示例 |
|------|------|------|
| `md5` | — | `action: "md5"` |
| `sha256` | — | `action: "sha256"` |
| `uppercase` | — | `action: "uppercase"` |
| `lowercase` | — | `action: "lowercase"` |
| `trim` | — | `action: "trim"` |
| `replace` | `args.pattern`, `args.replacement` | |
| `substring` | `args.start`, `args.length` | |
| `concat` | `args.columns`, `args.separator` | |
| `if_else` | `condition`, `then_value`, `else_value` | |
| `switch` | `cases: [{when, then}]`, `default` | |
| `format` | `args.precision`, `args.style`, `args.date_format`, `args.template` | |
| `split` | `method: delimiter/json/xml`, `separator`/`keys` | |
| `explode` | `method: delimiter/json/xml`, `separator`/`path`/`tag` | |

### group_apply（分组子 pipeline）

| 字段 | 类型 | 默认 | 说明 |
|------|------|------|------|
| `group_columns` | [str] | 必填 | 分组列名列表 |
| `pipeline` | [Step] | 必填 | 对每个分组执行的子 pipeline，支持所有操作类型 |
| `parallel` | bool | `false` | 是否并行处理分组 |
| `max_concurrency` | int | CPU 核数 | 并行模式下最大并发分组数 |
| `on_error` | str | `"abort"` | 错误处理 `"skip"` 跳过失败分组 / `"abort"` 失败即终止 |

> **子 pipeline 说明：**
> - 子 pipeline 内 `input` 不填时自动引用当前分组数据（别名 `_group`）
> - 子 pipeline 支持所有 13 种操作（包括 `write`、`group_apply` 等）
> - `write` 路径支持 `{分组列名}` 模板：`"output/group_{category}.csv"`
> - 每个分组的子 pipeline 在独立上下文中执行，互不干扰
> - 最终所有分组的输出纵向拼接为单一结果

## 完整链路示例

```yaml
version: "1.0"
name: "full_example"

datasets:
  categories:
    type: "csv"
    path: "data/categories.csv"

pipeline:
  # 1. 读取
  - operation: "read"
    source: { type: "csv", path: "data/sales.csv" }
    alias: "raw"

  # 2. 筛选
  - operation: "filter"
    input: "raw"
    conditions: [{ column: "amount", op: "gt", value: 0 }]

  # 3. 去重
  - operation: "dedup"
    subset: ["email"]
    keep: "first"

  # 4. 随机取样
  - operation: "sample"
    n: 50                           # 取样行数（也可用 fraction: 0.1）
    seed: 42                        # 可选：随机种子
    # with_replacement: false       # 可选：是否放回取样
    # shuffle: false                # 可选：是否打乱

  # 5. 排序
  - operation: "sort"
    by: [{ column: "amount", order: "desc" }]
    limit: 100

  # 6. 分组聚合
  - operation: "group_by"
    group_columns: ["category"]
    aggregations:
      - { column: "amount", function: "sum", alias: "total" }
    alias: "grouped"

  # 7. 分组子 pipeline（对每个分组独立执行操作）
  - operation: "group_apply"
    input: "raw"
    group_columns: ["category"]
    parallel: false                          # 可选：是否并行（默认 false）
    max_concurrency: 4                       # 可选：最大并发分组数
    on_error: "skip"                         # 可选：错误处理 skip | abort（默认 abort）
    pipeline:                                # 对每个分组执行的子 pipeline
      - operation: "sort"
        by: [{ column: "amount", order: "desc" }]
        limit: 3
      # write 路径支持 {column} 模板，替换为当前分组值
      - operation: "write"
        target: { type: "csv", path: "output/group_{category}.csv" }
    alias: "top_per_category"

  # 8. 连接
  - operation: "join"
    left: "grouped"
    right: { dataset: "categories" }
    how: "left"
    on: ["category"]

  # 9. 合并
  - operation: "union"
    input: "batch_1"
    inputs: ["batch_2"]

  # 10. 类型转换
  - operation: "cast"
    columns: { amount: "f64", id: "i32" }

  # 11. 计算列
  - operation: "with_columns"
    expressions:
      - { alias: "total", expr: "price * quantity" }

  # 12. 列变换
  - operation: "transform"
    transforms:
      - { column: "name", action: "uppercase" }
      - { column: "amount", action: "format", args: { precision: 2 } }
    alias: "enriched"

  # 13. 输出
  - operation: "write"
    input: "enriched"
    target: { type: "csv", path: "output/result.csv" }
    select_columns: ["name", "amount", "total"]
    output_types: { amount: "str" }

execution:
  mode: "streaming"
  temp_dir: "/ssd/tmp"
  low_memory: true
  n_threads: 4
  log_file: "pipeline.log"
  use_temp_files: true             # 每步结果写入临时文件（减少内存）
```
