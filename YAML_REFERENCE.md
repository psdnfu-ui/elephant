# YAML 配置详解

## 顶层结构

```yaml
version: "1.0"                    # 必填，语义版本（固定 1.0）
name: "pipeline_name"             # 可选：流水线名称
description: "描述"               # 可选：描述文本

schemas:                          # 可选：全局类型定义（key → { 列名: 类型 }）
  my_schema:
    id: "i64"
    name: "str"
    amount: "f64"

datasets:                         # 可选：预声明数据集（全局可用）
  lookup:
    type: "csv"
    path: "data/lookup.csv"
    has_header: true
    separator: ","

pipeline:                         # 单 pipeline 模式（与 tasks 互斥）
  - operation: "read"
    ...

tasks:                            # 多任务模式（与 pipeline 互斥）
  - name: "task_1"
    description: "描述"           # 可选
    pipeline: [...]

execution:                        # 可选：执行配置
  mode: "lazy"                    # lazy | eager | streaming（默认 lazy）
  temp_dir: "/ssd/tmp"            # spill-to-disk 临时目录
  low_memory: false               # 低内存模式（50GB+ 建议开启）
  n_threads: 4                    # 并行线程数（默认全部核心）
  read_chunk_size: 50000          # CSV 读取块大小（大文件建议 250000~1000000）
  collect_chunk_size: 50000       # streaming 模式块大小
  csv_has_header: true            # 全局 CSV 表头开关
  log_file: "pipeline.log"        # 日志文件（可选）
  log_level: "info"               # debug | info | warn
  use_temp_files: false           # 每步中间结果写入临时文件，减少内存
```

## 字段速查

### SourceDef（数据源，read 操作）

| 字段 | 类型 | 默认 | 说明 |
|------|------|------|------|
| `type` | str | 必填 | `"csv"` |
| `path` | str | 必填 | 文件路径 |
| `has_header` | bool | `true` | 是否有表头 |
| `separator` | str | `","` | 分隔符 |
| `schema` | map | — | 内联类型：`列名: 类型` |
| `schema_ref` | str | — | 引用全局 schema 名 |
| `column_names` | [str] | — | 无表头时手动指定列名 |
| `remote` | str | — | SFTP/FTP 远程连接名（引用 remote 子命令配置） |
| `remote_path` | str | — | 远程文件路径（与 remote 配合，替代本地 path） |

### ConditionRule（筛选条件，filter 操作）

| 字段 | 类型 | 说明 |
|------|------|------|
| `column` | str | 列名 |
| `op` | str | `eq` `neq` `gt` `gte` `lt` `lte` `between` `isin` `contains` `startswith` `endswith` `regex` |
| `value` | any | 比较值（字符串、数字、布尔、null、数组） |

### TargetDef（输出目标，write 操作）

| 字段 | 类型 | 默认 | 说明 |
|------|------|------|------|
| `type` | str | `"csv"` | `"csv"` / `"bash"` |
| `path` | str | 必填 | 输出路径。子 pipeline 中支持 `{column}` 模板替换分组值 |
| `has_header` | bool | `true` | 是否写表头 |
| `separator` | str | `","` | 分隔符 |
| `command` | str | — | bash 脚本路径 |
| `args` | [str] | — | bash 参数 |
| `confirm` | bool | `true` | bash 模式执行前确认 |
| `remote` | str | — | SFTP/FTP 远程连接名（写远程） |

### AggregationDef（聚合函数，group_by 操作）

| 字段 | 类型 | 说明 |
|------|------|------|
| `column` | str | 被聚合的列名 |
| `function` | str | `sum` `mean` `min` `max` `count` `first` `last` `std` `var` `n_unique` `median` `quantile` |
| `alias` | str | 结果列名（必填） |
| `quantile` | f64 | 仅 `function=quantile` 时使用（默认 0.5） |

### group_apply 操作

| 字段 | 类型 | 默认 | 说明 |
|------|------|------|------|
| `group_columns` | [str] | 必填 | 分组列名列表 |
| `pipeline` | [Step] | 必填 | 对每个分组执行的子 pipeline（YAML 字段名为 `pipeline`） |
| `parallel` | bool | `false` | 是否并行处理分组 |
| `max_concurrency` | int | CPU 核数 | 并行模式下最大并发分组数 |
| `on_error` | str | `"abort"` | `"skip"` 跳过失败分组 / `"abort"` 失败即终止 |

子 pipeline 内 `input` 不填时自动引用当前分组。`write` 路径支持 `{分组列名}` 模板替换。

### TransformAction（变换动作，transform 操作）

| 动作 | 参数 | 说明 |
|------|------|------|
| `md5` | — | MD5 哈希（hex） |
| `sha256` | — | SHA256 哈希（hex） |
| `uppercase` | — | 转大写 |
| `lowercase` | — | 转小写 |
| `trim` | — | 去除两端空白 |
| `replace` | `args.pattern`, `args.replacement` | 字符串替换 |
| `substring` | `args.start`, `args.length` | 截取子串 |
| `concat` | `args.columns`, `args.separator` | 拼接多列 |
| `if_else` | `condition`, `then_value`, `else_value` | 条件判断 |
| `switch` | `cases: [{when, then}]`, `default` | 多分支匹配 |
| `format` | `args.precision`, `args.style`, `args.date_format`, `args.template` | 格式化 |
| `split` | `method: delimiter/json` | 一列拆多列 |
| `explode` | `method: delimiter/json` | 一列拆多行 |

## CLI 命令参考

```sh
elephant run <YAML_FILE>              # 运行 YAML 流水线
elephant create [--output FILE]       # 创建基础样例（默认 pipeline.yaml）
elephant help                         # 显示本文档

elephant remote add <NAME>            # 添加 SFTP/FTP 远程连接
    --type <sftp|ftp>                 # 连接类型（默认 sftp）
    [--host <HOST>]                   # 主机地址（不提供则交互式输入）
    [--port <PORT>]                   # 端口（不提供则交互式输入）
    [--user <USER>]                   # 用户名（不提供则交互式输入）
    [--password <PASS>]               # 密码
    [--path <PATH>]                   # 默认远程路径
    [--desc <DESC>]                   # 描述

elephant remote list                  # 列出所有远程连接
elephant remote show <NAME>           # 显示详情（密码打码）
elephant remote remove <NAME>         # 删除远程连接
```

## 完整链路示例

```yaml
version: "1.0"
name: "full_example"

datasets:
  categories:
    type: "csv"
    path: "data/categories.csv"

pipeline:
  # 1. 读取（本地）
  - operation: "read"
    source: { type: "csv", path: "data/sales.csv" }
    alias: "raw"

  # 2. 读取（远程 SFTP）
  - operation: "read"
    source:
      type: "csv"
      remote: "myserver"
      remote_path: "/data/input.csv"
      has_header: true
    alias: "remote_data"

  # 3. 筛选
  - operation: "filter"
    input: "raw"
    logic: "and"
    conditions:
      - { column: "amount", op: "gt", value: 0 }

  # 4. 去重
  - operation: "dedup"
    subset: ["email"]
    keep: "first"

  # 5. 随机取样
  - operation: "sample"
    n: 50
    seed: 42

  # 6. 排序
  - operation: "sort"
    by: [{ column: "amount", order: "desc" }]
    limit: 100

  # 7. 分组聚合
  - operation: "group_by"
    group_columns: ["category"]
    aggregations:
      - { column: "amount", function: "sum", alias: "total" }
      - { column: "id", function: "count", alias: "cnt" }
    alias: "grouped"

  # 8. 分组子 pipeline
  - operation: "group_apply"
    input: "raw"
    group_columns: ["category"]
    parallel: false
    on_error: "skip"
    pipeline:
      - operation: "sort"
        by: [{ column: "amount", order: "desc" }]
        limit: 3
      - operation: "write"
        target: { type: "csv", path: "output/group_{category}.csv" }
    alias: "top_per_category"

  # 9. 表连接
  - operation: "join"
    left: "grouped"
    right: { dataset: "categories" }
    how: "left"
    on: ["category"]

  # 10. 纵向合并
  - operation: "union"
    input: "batch_1"
    inputs: ["batch_2"]

  # 11. 类型转换
  - operation: "cast"
    columns: { amount: "f64", id: "i32" }

  # 12. 计算列
  - operation: "with_columns"
    expressions:
      - { alias: "total", expr: "price * quantity" }

  # 13. 列变换
  - operation: "transform"
    transforms:
      - { column: "name", action: "uppercase" }
      - { column: "amount", action: "format", args: { precision: 2 } }
    alias: "enriched"

  # 14. 本地输出
  - operation: "write"
    input: "enriched"
    target: { type: "csv", path: "output/result.csv" }
    select_columns: ["name", "amount", "total"]

  # 15. 远程输出
  - operation: "write"
    input: "enriched"
    target:
      type: "csv"
      remote: "myserver"
      path: "/data/result.csv"

execution:
  mode: "streaming"
  temp_dir: "/ssd/tmp"
  low_memory: true
  n_threads: 4
  log_file: "pipeline.log"
  use_temp_files: true
```
