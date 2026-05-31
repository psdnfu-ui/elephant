# YAML 配置参考

## CLI 命令


| 命令                                     | 说明                                         |
| -------------------------------------- | ------------------------------------------ |
| `elephant run <FILE>`                  | 运行 YAML 流水线（执行前预校验）                        |
| `elephant run <FILE> --dry-run`        | 仅预执行校验 + 打印报告                              |
| `elephant run <FILE> -y`               | 跳过 WARNING 确认（CI / 自动化）                    |
| `elephant run <FILE> --workspace PATH` | 覆盖 YAML `execution.workspace`              |
| `elephant run <FILE> --resume`         | 断点续跑（跳过 checkpoint 已完成步骤）                  |
| `elephant sql "..."`                   | 执行单条 Spark-SQL（与 run 共用 workspace/catalog） |
| `elephant sql --tui`                   | 交互式 SQL TUI                                |


> **workspace 优先级**：CLI `--workspace` > YAML `execution.workspace` > 默认 `./.workspace`

### 预执行校验（preflight）

执行前静态分析 pipeline，输出 ERROR / WARNING / INFO：


| 级别      | 行为                                                           |
| ------- | ------------------------------------------------------------ |
| ERROR   | 阻断（别名不存在、必填字段缺失、不支持的 join 类型等）                               |
| WARNING | 须 `-y` 或交互确认后继续（缺 collect、shard_key 不匹配、join 非 co-located 等） |
| INFO    | 仅提示（如 group_by→write 将二次 key merge）                          |


常见规则：`R01` key 算子缺 collect；`R02` shard_key 与 key 列不一致；`R03` sort→write 无 collect；`R04` group_by→write 二次 merge；`R06` join 非 co-located。

### remote 子命令 — 管理远程连接

```sh
elephant remote add <NAME>      # 添加 SFTP/FTP 远程连接
elephant remote list            # 列出所有远程连接
elephant remote show <NAME>     # 显示连接详情
elephant remote remove <NAME>   # 删除连接
```

**remote add 参数：**


| 参数           | 说明                      | 必填   |
| ------------ | ----------------------- | ---- |
| `<NAME>`     | 连接名称                    | 是    |
| `--type`     | `sftp` / `ftp`（默认 sftp） | 否    |
| `--host`     | 主机地址                    | 交互必填 |
| `--port`     | 端口                      | 交互必填 |
| `--user`     | 用户名                     | 交互必填 |
| `--password` | 密码                      | 否    |
| `--path`     | 默认远程路径                  | 否    |
| `--desc`     | 描述信息                    | 否    |


> 交互模式：host/port/user 未通过 CLI 提供时，自动交互式提示。
> 覆盖确认：名称已存在时显示旧配置并要求 `y/N` 确认。

---

## 顶层结构

```yaml
version: "1.0"                    # 必填，固定 1.0
name: "名称"                      # 可选
description: "描述"               # 可选

schemas:                          # 可选：全局类型定义
  my_schema:
    id: "i64"
    name: "str"

datasets:                         # 可选：预声明数据集
  lookup:
    type: "csv"
    path: "data/lookup.csv"
  raw_no_header:                   # 无表头 CSV 示例
    type: "csv"
    path: "data/no_header/*.csv"
    has_header: false
    column_names: ["id", "name", "amount"]   # 手动指定列名
    # 或通过 schema_inline / schema 自动推断列名

pipeline:                         # 单 pipeline（与 tasks 互斥）
  - operation: "read"
    ...

tasks:                            # 多任务（与 pipeline 互斥）
  - name: "task_1"
    pipeline: [...]

execution:                        # 可选：执行配置
  shard_size_mb: 16               # 分片大小（默认 16MB）
  n_threads: 4                    # 并行线程数（默认 4，其他算子 fallback）
  read_threads: 2                 # read 读取线程数（默认 1，多文件 glob 时有效）
  write_threads: 4                # read 写入线程数（默认 n_threads-1 或 3）
  resume: false                   # 断点续跑：跳过已完成步骤
  workspace: "./.workspace"        # 工作区目录（存中间 Parquet 分片 + checkpoint）
  read_chunk_size: 50000
  log_file: "pipeline.log"
  log_level: "info"               # debug | info | warn
```

---

## 操作类型（17 种，含 sql）

### sql — 执行 Spark-SQL

与 `elephant sql` 共用 `ElephantSession`、workspace 与 catalog。SQL 语法详见 [SQL_REFERENCE.md](../SQL_REFERENCE.md)。


| 字段                  | 类型  | 说明                                                            |
| ------------------- | --- | ------------------------------------------------------------- |
| `statement` / `sql` | str | 必填，单条 SQL 语句                                                  |
| `input`             | str | 可选，将 legacy pipeline 别名注册为 TEMP TABLE `_pipe_{input}` 后执行 SQL |
| `alias`             | str | 可选，SELECT 结果物化为 pipeline 别名，供后续 write/join 等步骤引用              |


```yaml
- operation: sql
  statement: |
    CREATE TEMP TABLE orders OPTIONS(path='tests/fixtures/orders.csv')

- operation: sql
  statement: |
    SELECT customer, count(*) AS n FROM orders GROUP BY customer
  alias: counts

- operation: write
  input: counts
  target:
    type: csv
    path: output/result.csv
```

### read — 读取数据


| 字段                     | 类型    | 默认            | 说明                                        |
| ---------------------- | ----- | ------------- | ----------------------------------------- |
| `source.type`          | str   | `"csv"`       | `csv`                                     |
| `source.path`          | str   | 必填            | 文件路径                                      |
| `source.has_header`    | bool  | `true`        | 是否有表头                                     |
| `source.separator`     | str   | `","`         | 分隔符                                       |
| `source.schema`        | map   | —             | 内联类型 `列名: 类型`                             |
| `source.schema_ref`    | str   | —             | 引用全局 schema                               |
| `source.column_names`  | [str] | —             | 无表头时列名                                    |
| `source.remote`        | str   | —             | 远程连接名（**仅 read 算子**）                      |
| `source.remote_path`   | str   | —             | 远程文件路径（**仅 read 算子**）                     |
| `source.glob`          | bool  | `false`       | 通配符匹配多文件                                  |
| `source.align_columns` | bool  | `false`       | 对齐不同文件的列（缺失列填 null）                       |
| `source.compression`   | str   | —             | 压缩格式：tar / tar.gz / tgz / zip / zstd / gz |
| `dataset`              | str   | —             | 引用 datasets 段中预声明的数据集名（与 source 互斥）       |
| `read_threads`         | int   | `1`           | 读取线程数（多文件时并行读，覆盖 execution.read_threads）  |
| `write_threads`        | int   | `n_threads-1` | 写入分片线程数（覆盖 execution.write_threads）       |


```yaml
# 本地 CSV（通配符 + 压缩）
- operation: "read"
  source:
    type: "csv"
    path: "data/*.csv.zst"
    glob: true
    compression: "zstd"
    align_columns: true
  alias: "src"

# 引用预声明数据集
- operation: "read"
  dataset: "lookup"
  alias: "lkp"

# 本地 CSV
- operation: "read"
  source: { type: "csv", path: "data/input.csv" }
  alias: "src2"

# 远程 SFTP
- operation: "read"
  source:
    type: "csv"
    remote: "myserver"
    remote_path: "/data/input.csv"
  alias: "remote"
```

### collect — 跨目录合并 / 惰性标记 / 重新分片

> **远程 IO**：collect 不支持 `remote` / `remote_path`；远程数据须先经 `read` 算子下载到本地 FileSet。


| 字段                  | 类型    | 默认            | 说明                                       |
| ------------------- | ----- | ------------- | ---------------------------------------- |
| `directories`       | [str] | —             | 目录数据集名称列表（跨目录合并模式）                       |
| `add_source_column` | bool  | `true`        | 是否添加 `_source_file` 列                    |
| `shard_by`          | [str] | —             | 重新分片字段（v0.13.0），为空时整行 hash；不配置时惰性标记      |
| `read_threads`      | int   | `1`           | 读取线程数（多文件时并行读，覆盖 execution.read_threads） |
| `write_threads`     | int   | `n_threads-1` | hash 分片写入线程数（覆盖 execution.write_threads） |


```yaml
datasets:
  dir_a:
    type: "csv"
    path: "/data/dir_a/*.csv.zst"
    compression: "zstd"
    has_header: true
    align_columns: true
  dir_b:
    type: "csv"
    path: "/data/dir_b/*.csv.zst"
    compression: "zstd"
    has_header: true
    align_columns: true

pipeline:
  - operation: "collect"
    directories: ["dir_a", "dir_b"]
    alias: "merged"

  - operation: "dedup"
    input: "merged"
    subset: ["id"]
    keep: "first"
    alias: "deduped"

  - operation: "group_apply"
    input: "deduped"
    group_columns: ["_source_file"]
    pipeline:
      - operation: "write"
        target: { type: "csv", path: "output/{_source_file}" }
```

### filter — 条件筛选


| 字段           | 类型   | 默认      | 说明           |
| ------------ | ---- | ------- | ------------ |
| `conditions` | list | 必填      | 条件列表         |
| `logic`      | str  | `"and"` | `and` / `or` |


**操作符：** `eq` `neq` `gt` `gte` `lt` `lte` `between` `isin` `contains` `startswith` `endswith` `regex`

```yaml
- operation: "filter"
  logic: "and"
  conditions:
    - { column: "amount", op: "gt", value: 100 }
    - { column: "name", op: "contains", value: "Widget" }
```

### dedup — 去重


| 字段       | 类型    | 默认        | 说明               |
| -------- | ----- | --------- | ---------------- |
| `subset` | [str] | 必填        | 去重列              |
| `keep`   | str   | `"first"` | `first` / `last` |


### sample — 随机取样


| 字段                 | 类型    | 默认      | 说明                   |
| ------------------ | ----- | ------- | -------------------- |
| `n`                | int   | —       | 取样行数（与 fraction 二选一） |
| `fraction`         | float | —       | 取样比例 0~1             |
| `seed`             | int   | —       | 随机种子                 |
| `with_replacement` | bool  | `false` | 放回取样                 |
| `shuffle`          | bool  | `false` | 打乱                   |


### sort — 排序


| 字段            | 类型  | 默认      | 说明             |
| ------------- | --- | ------- | -------------- |
| `by[].column` | str | 必填      | 排序列            |
| `by[].order`  | str | `"asc"` | `asc` / `desc` |
| `limit`       | int | —       | 行数限制           |


**铁律：** 须前置 `collect(shard_by=排序键)`。预执行缺 collect 时 WARNING。`sort → write` 按 FileSet 分片索引顺序 merge。

### group_by — 分组聚合


| 字段              | 类型    | 默认        | 说明                                    |
| --------------- | ----- | --------- | ------------------------------------- |
| `group_columns` | [str] | 必填        | 分组列                                   |
| `aggregations`  | list  | 必填        | 聚合函数                                  |
| `read_threads`  | int   | execution | 与 read 相同：partial map Reader/Worker 数 |
| `write_threads` | int   | execution | partial parquet Writer 数              |


**铁律：** 须前置 `collect(shard_by=group_columns)` 且 `shard_key == group_columns`。`group_by → write` 直连时输出 partial 分片，write 按 group_columns + aggregations 二次 key merge。

```yaml
- operation: "collect"
  shard_by: ["category"]
  alias: "collected"
- operation: "group_by"
  input: "collected"
  group_columns: ["category"]
  aggregations:
    - { column: "amount", function: "sum", alias: "total" }
- operation: "write"
  input: "grouped"
  target: { type: "csv", path: "output/out.csv" }
```

**P1 聚合函数：** `sum` `count` `min` `max` `first` `last`（`mean` 等延后）

```yaml
- operation: "group_by"
  group_columns: ["category"]
  aggregations:
    - { column: "amount", function: "sum", alias: "total" }
    - { column: "id", function: "count", alias: "cnt" }
```

### group_apply — 分组子 pipeline

对每个分组独立执行子 pipeline，结果纵向合并。外层并行模型与 read 相同（Reader → Worker → Writer）；组内 sub_pipeline 顺序调度。


| 字段                | 类型     | 默认          | 说明                           |
| ----------------- | ------ | ----------- | ---------------------------- |
| `group_columns`   | [str]  | 必填          | 分组列                          |
| `pipeline`        | [Step] | 必填          | 子 pipeline 步骤                |
| `parallel`        | bool   | `false`     | 并行处理各组                       |
| `max_concurrency` | int    | `n_threads` | Worker 池大小上限                 |
| `on_error`        | str    | `"abort"`   | `skip` / `abort`             |
| `read_threads`    | int    | execution   | 与 read 相同（预留 scan/concat 阶段） |
| `write_threads`   | int    | execution   | 与 read 相同                    |


> 子 pipeline 禁止 `collect`、`group_apply`、`read`。子 pipeline 内 `write` 路径支持 `{column}` 模板替换（如 `output/group_{category}.csv`）。

```yaml
- operation: "group_apply"
  group_columns: ["category"]
  pipeline:
    - operation: "sort"
      by: [{ column: "amount", order: "desc" }]
      limit: 3
    - operation: "write"
      target: { type: "csv", path: "output/group_{category}.csv" }
  alias: "top"
```

### join — 表连接


| 字段              | 类型          | 默认         | 说明                                       |
| --------------- | ----------- | ---------- | ---------------------------------------- |
| `right`         | SourceOrRef | 必填         | 右表                                       |
| `how`           | str         | `"inner"`  | P1：`inner` / `left`；`outer` / `cross` 延后 |
| `on`            | [str]       | —          | 同名键（P1 单列）                               |
| `left_on`       | [str]       | —          | 左键（P2）                                   |
| `right_on`      | [str]       | —          | 右键（P2）                                   |
| `suffix`        | str         | `"_right"` | 重复列后缀                                    |
| `read_threads`  | int         | execution  | 与 read 相同：Reader/Worker 数                |
| `write_threads` | int         | execution  | Writer 数                                 |


推荐前置 `collect(shard_by=on)` 使左右表同 key 落在同一 hash 分片，走 co-located 分片对 join；否则 broadcast-right 流式 join（右表广播 hash index，左表 shard_pipeline）。

```yaml
- operation: "join"
  input: "orders"
  right:
    dataset: "customers"
  how: "left"
  on: ["customer_id"]
  alias: "enriched"
```

### union — 纵向合并


| 字段       | 类型          | 默认  | 说明             |
| -------- | ----------- | --- | -------------- |
| `inputs` | [str]       | 必填  | 数据集列表（自动按别名去重） |
| `with`   | SourceOrRef | —   | 追加单个数据源        |


> `input`、`inputs`、`with` 中的数据集别名会自动去重。同一别名只参与一次合并，避免数据翻倍。

### cast — 类型转换


| 字段        | 类型   | 默认  | 说明       |
| --------- | ---- | --- | -------- |
| `columns` | map  | 必填  | `列名: 类型` |
| `strict`  | bool | —   | 严格模式     |


### with_columns — 计算列


| 字段                    | 类型  | 默认  | 说明                                   |
| --------------------- | --- | --- | ------------------------------------ |
| `expressions[].alias` | str | 必填  | 结果列名                                 |
| `expressions[].expr`  | str | 必填  | 表达式如 `price * quantity`（与 value 二选一） |
| `expressions[].value` | any | —   | 常量值（字符串/数字/布尔），与 expr 二选一            |


### transform — 列变换

> **远程 IO**：transform 不支持远程读写；仅处理上游本地 FileSet。
>
> **线程模型**：`filter`、`sort`、`cast`、`rename`、`sample`、`dedup`、`fill_null`、`with_columns` 与 `transform` 共用 `shard_map` 三阶段管线，均支持 `read_threads` / `write_threads`（与 execution 默认值一致）。


| 字段               | 类型    | 默认            | 说明                                    |
| ---------------- | ----- | ------------- | ------------------------------------- |
| `read_threads`   | int   | `1`           | 读取输入分片线程数（覆盖 execution.read_threads）  |
| `write_threads`  | int   | `n_threads-1` | 写入输出分片线程数（覆盖 execution.write_threads） |
| `input_columns`  | [str] | —             | 算子执行前保留的列                             |
| `output_columns` | [str] | —             | 算子执行后保留的列                             |



| 动作              | 参数                                            | 说明          |
| --------------- | --------------------------------------------- | ----------- |
| `md5`           | —                                             | MD5 哈希      |
| `sha256`        | —                                             | SHA256 哈希   |
| `uppercase`     | —                                             | 转大写         |
| `lowercase`     | —                                             | 转小写         |
| `trim`          | —                                             | 去空格         |
| `replace`       | `args.pattern`, `args.replacement`            | 正则替换        |
| `substring`     | `args.start`, `args.end` 或 `args.length`      | 截取          |
| `concat`        | `args.columns`, `args.separator`              | 拼接          |
| `if_else`       | `condition`, `then_value`, `else_value`       | 条件分支        |
| `switch`        | `cases`, `default`                            | 多分支         |
| `format`        | `args.template`                               | 模板替换 `{列名}` |
| `split`         | `args.delimiter`, `args.index`                | 按分隔符拆分      |
| `explode`       | `args.delimiter`                              | 按分隔符展开为多行   |
| `regex_extract` | `args.pattern`, `args.groups[].{name, index}` | 正则提取多列      |


### rename — 列重命名

```yaml
- operation: "rename"
  rename_map:
    old_name: "new_name"
    amount: "price"
```

### fill_null — 空值填充

```yaml
- operation: "fill_null"
  fill_values: { amount: 0, status: "未知" }
```

### write — 输出


| 字段                  | 类型    | 默认        | 说明                                                     |
| ------------------- | ----- | --------- | ------------------------------------------------------ |
| `target.type`       | str   | `"csv"`   | `csv` / `bash`                                         |
| `target.path`       | str   | 必填        | 输出路径                                                   |
| `target.has_header` | bool  | `true`    | 写表头                                                    |
| `target.separator`  | str   | `","`     | 分隔符                                                    |
| `target.command`    | str   | —         | bash 脚本                                                |
| `target.remote`     | str   | —         | 远程连接名（**仅 write 算子**）                                  |
| `streaming`         | bool  | `false`   | 手动流式输出（ExecutionMode::Streaming 下自动启用 sink_csv）        |
| `input_columns`     | [str] | —         | 输入列筛选（算子执行前保留这些列，其余丢弃）                                 |
| `output_columns`    | [str] | —         | 输出列筛选（算子执行后保留这些列，其余丢弃）                                 |
| `output_types`      | map   | —         | 输出前类型转换                                                |
| `read_threads`      | int   | execution | 并行读取输入分片（与 read 相同）                                    |
| `write_threads`     | int   | execution | 大 Parquet 单文件 row-group 并行读时的 sink 配置；多分片 merge 阶段顺序写出 |


> **线程模型**：FileSet 输入走流式读取，不再 `read_all()` 全表入内存。多分片时 Reader 池并行将各分片转为 temp part，再顺序 merge 到目标文件；单大 Parquet 支持 row-group 并行读 + bounded channel + 增量写出。

```yaml
# 本地 CSV
- operation: "write"
  target: { type: "csv", path: "output/result.csv" }

# 远程 SFTP
- operation: "write"
  target: { type: "csv", remote: "myserver", path: "/data/output.csv" }
```

---

## 完整链路示例

```yaml
version: "1.0"
name: "full_example"

datasets:
  categories:
    type: "csv"
    path: "data/categories.csv"

pipeline:
  - operation: "read"
    source: { type: "csv", path: "data/sales.csv" }
    alias: "raw"

  - operation: "filter"
    input: "raw"
    conditions: [{ column: "amount", op: "gt", value: 0 }]

  - operation: "dedup"
    subset: ["email"]
    keep: "first"

  - operation: "sample"
    n: 50
    seed: 42

  - operation: "sort"
    by: [{ column: "amount", order: "desc" }]
    limit: 100

  - operation: "group_by"
    group_columns: ["category"]
    aggregations:
      - { column: "amount", function: "sum", alias: "total" }
    alias: "grouped"

  - operation: "group_apply"
    input: "raw"
    group_columns: ["category"]
    parallel: false
    pipeline:
      - operation: "sort"
        by: [{ column: "amount", order: "desc" }]
        limit: 3
      - operation: "write"
        target: { type: "csv", path: "output/group_{category}.csv" }
    alias: "top"

  - operation: "join"
    left: "grouped"
    right: { dataset: "categories" }
    how: "left"
    on: ["category"]

  - operation: "union"
    inputs: ["batch1", "batch2"]

  - operation: "cast"
    columns: { amount: "f64", id: "i32" }

  - operation: "with_columns"
    expressions:
      - { alias: "total", expr: "price * quantity" }

  - operation: "transform"
    transforms:
      - { column: "name", action: "uppercase" }
    alias: "enriched"

  - operation: "write"
    input: "enriched"
    target: { type: "csv", path: "output/result.csv" }
    input_columns: ["name", "amount", "total"]

execution:
```

