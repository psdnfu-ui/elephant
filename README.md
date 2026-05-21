# elephant

YAML 驱动的 CSV 数据处理流水线，基于 Rust + Polars。

## 快速开始

### 安装

```sh
# 编译项目
cargo build --release

# 运行流水线
cargo run -- examples/demo_01_filter_sort.yaml
```

### 基本用法

```sh
cargo run -- <yaml配置文件路径>
```

## YAML 语义定义

### 顶层结构

```yaml
version: "1.0"                    # 语义版本（固定为 1.0）
name: "pipeline_name"             # 可选：流水线名称
description: "描述文本"           # 可选：描述

schemas:                          # 可选：全局类型定义（被后续引用）
  my_schema:
    column1: "i64"
    column2: "str"

datasets:                         # 可选：预声明数据集（全局可用）
  lookup:
    type: "csv"
    path: "data/lookup.csv"
    schema: "my_schema"

# 单 pipeline 模式（向后兼容）
pipeline:                         # 操作步骤列表
  - operation: "read"
    ...
  - operation: "filter"
    ...

# 多任务模式（v1.0 新增）
tasks:                            # 多个独立任务，顺序执行，任务间可引用输出
  - name: "task_1"
    description: "第一个任务"
    pipeline:
      - operation: "read"
        ...
  - name: "task_2"
    description: "引用 task_1 的输出"
    pipeline:
      - operation: "group_by"
        input: "task_1_output"    # 自动跨任务查找
      - operation: "join"
        right:
          task_output: "task_1:another_output"  # 显式跨任务引用

execution:                        # 可选：执行配置
  mode: "lazy"                    # lazy | eager | streaming（默认 lazy）
  collect_chunk_size: 50000       # streaming 模式块大小
```

## 操作类型

### read — 读取数据

从 CSV 读取数据，可指定每列的类型。

```yaml
- operation: "read"
  source:
    type: "csv"
    path: "data/input.csv"
    has_header: true              # 默认 true
    separator: ","                # 默认 ","
    # 无表头时手动指定列名
    has_header: false
    column_names: ["id", "name", "amount"]
    schema:                       # 内联类型定义
      id: "i64"
      name: "str"
      amount: "f64"
  alias: "src"                    # 输出数据集的名称
```

### filter — 条件筛选

```yaml
- operation: "filter"
  input: "src"                    # 输入数据集（省略则取上一步输出）
  logic: "and"                    # and | or（默认 and）
  conditions:
    - column: "amount"
      op: "gte"                   # eq|neq|gt|gte|lt|lte|between|isin
      value: 100
    - column: "name"
      op: "contains"
      value: "搜索词"
  alias: "filtered"
```

**支持的操作符：**

| 操作符 | 说明 | 示例值 |
|--------|------|--------|
| `eq` | 等于 | `"Active"`, `100`, `true` |
| `neq` | 不等于 | `null` |
| `gt` | 大于 | `100` |
| `gte` | 大于等于 | `0` |
| `lt` | 小于 | `1000` |
| `lte` | 小于等于 | `500` |
| `between` | 区间 | `[0, 100]` |
| `isin` | 属于列表 | `["A", "B", "C"]` |
| `contains` | 包含子串 | `"keyword"` |
| `startswith` | 以...开头 | `"prefix"` |
| `endswith` | 以...结尾 | `"suffix"` |
| `regex` | 正则匹配 | `"^pattern"` |

### dedup — 去重

按指定字段去除重复行。

```yaml
- operation: "dedup"
  input: "src"
  subset: ["email", "phone"]    # 按这些列判断重复
  keep: "first"                 # first（保留第一条）| last（保留最后一条）
  alias: "unique_data"
```

### sort — 排序

```yaml
- operation: "sort"
  input: "filtered"
  by:
    - column: "amount"
      order: "desc"               # asc | desc（默认 asc）
    - column: "date"
      order: "asc"
  limit: 50                       # 可选：结果行数限制
  alias: "sorted"
```

### group_by — 分组聚合

```yaml
- operation: "group_by"
  input: "src"
  group_columns: ["category", "region"]
  aggregations:
    - column: "amount"
      function: "sum"             # sum|mean|min|max|count|std|var|median|n_unique
      alias: "total_amount"
    - column: "id"
      function: "count"
      alias: "order_count"
  alias: "grouped"
```

### join — 表连接

```yaml
# 方法一：左右键同名
- operation: "join"
  left: "grouped"
  right:
    dataset: "lookup"             # 引用预声明数据集
  how: "left"                     # left|inner|outer|cross（默认 left）
  on: ["category"]
  suffix: "_r"                    # 右表重复列后缀（默认 "_right"）
  alias: "joined"

# 方法二：左右键不同名
- operation: "join"
  right:
    type: "csv"
    path: "data/ref.csv"
  how: "inner"
  left_on: ["cat_id"]
  right_on: ["category_id"]

# 方法三：右表直接来自 CSV
- operation: "join"
  right:
    type: "csv"
    path: "data/external.csv"
    has_header: true

# 方法四：跨任务引用其他任务的输出
- operation: "join"
  right:
    task_output: "task_1:clean_data"   # 引用 task_1 的 clean_data 输出
```

### union — 纵向合并

```yaml
- operation: "union"
  input: "batch_2023"
  inputs: ["batch_2024", "batch_2025"]   # 多个已注册数据集
  # with:                                # 或直接引用 CSV
  #   type: "csv"
  #   path: "data/more.csv"
  alias: "combined"
```

### cast — 类型转换

```yaml
- operation: "cast"
  input: "src"
  columns:
    amount: "f64"
    count: "i32"
    date_str: "date"              # 字符串 → 日期
  strict: false                   # 严格模式（转换失败是否报错）
```

### transform — 列数据处理脚本

对指定列执行变换脚本，支持 MD5/SHA256 哈希、字符串处理、条件判断。

```yaml
- operation: "transform"
  input: "src"
  transforms:
    # MD5 哈希
    - column: "email"
      action: "md5"
      alias: "email_hash"

    # 字符串转大写
    - column: "name"
      action: "uppercase"

    # 字符串替换
    - column: "description"
      action: "replace"
      args:
        pattern: "old"
        replacement: "new"

    # if-else 条件判断
    - column: "amount"
      action: "if_else"
      condition:
        column: "amount"
        op: "gte"
        value: 100
      then_value: "HIGH"
      else_value: "LOW"
      alias: "amount_level"

    # 数字格式化（科学计数法 + 小数位）
    - column: "amount"
      action: "format"
      args:
        precision: 4
        style: "scientific"    # decimal | scientific | currency

    # 日期格式化
    - column: "date_col"
      action: "format"
      args:
        date_format: "%Y-%m-%d"

    # 分隔符拆分：一列 → 多列
    - column: "full_address"
      action: "split"
      args:
        method: "delimiter"
        separator: ","
        fields: ["city", "district", "street"]

    # JSON 嵌套路径拆分
    - column: "json_data"
      action: "split"
      args:
        method: "json"
        keys: ["user.name", "user.address.city"]  # 支持 a.b.c

    # XML 嵌套标签拆分
    - column: "xml_data"
      action: "split"
      args:
        method: "xml"
        keys: ["person.name", "person.age"]

    # explode 拆分成多行（其他列自动复制）
    - column: "items"
      action: "explode"
      args:
        method: "delimiter"    # 或 json(path) / xml(tag)
        separator: ","

    # 多动作管道（trim → lowercase → md5 依次传导）
    - column: "email"
      actions:
        - action: "trim"
        - action: "lowercase"
        - action: "md5"
      alias: "email_hash"

    # switch-case 多分支匹配
    - column: "category"
      action: "switch"
      cases:
        - when: "A"
          then: "Electronics"
        - when: "B"
          then: "Appliances"
        - when: "C"
          then: "Clothing"
      default: "Unknown"
      alias: "category_name"
  alias: "transformed"
```

**支持的动作：**

| 动作 | 说明 | 参数 |
|------|------|------|
| `md5` | MD5 hex 哈希 | — |
| `sha256` | SHA256 hex 哈希 | — |
| `uppercase` | 转大写 | — |
| `lowercase` | 转小写 | — |
| `trim` | 去除首尾空格 | — |
| `replace` | 字符串替换 | `args.pattern`, `args.replacement` |
| `substring` | 截取子串 | `args.start`, `args.length` |
| `concat` | 拼接多列 | `args.columns`, `args.separator` |
| `if_else` | 条件判断 | `condition`, `then_value`, `else_value` |
| `switch` | 多分支匹配 | `cases: [{ when, then }]`, `default` |
| `format` | 列格式化 | `args.precision`, `args.style`, `args.date_format`, `args.template` |
| `split` | 一列拆多列 | `method`, `separator`, `fields`（delimiter）；`keys`（json/xml，支持 `a.b.c` 嵌套路径） |
| `explode` | 一列拆多行 | `method`, `separator`（delimiter）；`path`（json）；`tag`（xml） |

### with_columns — 计算列

```yaml
- operation: "with_columns"
  input: "src"
  expressions:
    - alias: "total_price"
      expr: "price * quantity"
    - alias: "tax"
      expr: "total_price * 0.13"
    - alias: "profit"
      expr: "(price - cost) * quantity"
```

支持的表达式：列引用、数字字面量、`+` `-` `*` `/` 运算、括号分组。

### write — 输出

```yaml
- operation: "write"
  input: "result"
  target:
    type: "csv"                   # csv（本地）| bash（调用脚本）
    path: "output/result.csv"
    has_header: true              # false 则不输出表头行
    separator: ","
  select_columns: ["id", "name", "total"]  # 只输出指定列，按此顺序
  output_types:                             # 输出前自动转换类型
    amount: "f64"
    id: "str"

# bash 模式：调用外部脚本处理
- operation: "write"
  input: "result"
  target:
    type: "bash"
    command: "scripts/process.sh"  # 脚本路径
    path: "output/final.csv"       # 输出目标路径
    args: ["--format", "json"]     # 额外参数
    confirm: true                  # 执行前确认（默认 true）
```

## 数据类型映射

| YAML 类型 | Polars 类型 |
|-----------|------------|
| `str` | `Utf8` |
| `i8`, `i16`, `i32`, `i64` | `Int8/16/32/64` |
| `u8`, `u16`, `u32`, `u64` | `UInt8/16/32/64` |
| `f32`, `f64` | `Float32/64` |
| `bool` | `Boolean` |
| `date` | `Date` |
| `datetime` | `Datetime(Ms, None)` |
| `cat` | `Categorical` |
| `list<str>` | `List(Utf8)` |

## 执行模式

| 模式 | 行为 | 适用场景 |
|------|------|----------|
| `lazy`（默认） | 构建查询计划，write 时统一执行。Polars 自动优化查询 | 中等数据集，日常使用 |
| `eager` | 每步立即计算，打印每步行数 | 小数据集，调试 |
| `streaming` | 流式分块处理，write 时启用 `with_streaming(true)` | 大数据集，内存受限 |

```yaml
execution:
  mode: "streaming"
  collect_chunk_size: 100000
  log_file: "pipeline.log"       # 日志文件（可选）
  log_level: "info"              # debug | info | warn
```

## 大文件优化（50GB+）

针对海量数据场景，提供以下优化配置：

| 配置项 | 默认值 | 大文件推荐 | 说明 |
|--------|--------|-----------|------|
| `temp_dir` | 系统 `/tmp` | `/ssd/polars_tmp` | Polars 临时文件目录（sort/join 时自动 spill-to-disk） |
| `low_memory` | `false` | `true` | 低内存模式，减少缓存 |
| `n_threads` | 全部核心 | `4` | 限制并行线程数，避免 OOM |
| `read_chunk_size` | `50000` | `250000~1000000` | 读取块大小，大块减少 IO 次数 |

```yaml
execution:
  mode: "streaming"           # 必须使用 streaming 模式
  temp_dir: "/ssd/polars_tmp" # 高速 SSD 临时目录
  low_memory: true            # 低内存模式
  n_threads: 4                # 限制线程数
  read_chunk_size: 500000     # 大块读取
```

**原理：**
- `sink_csv` 替代 `collect() + write`：逐块处理，内存峰值恒定（~200MB）
- `POLARS_TEMP_DIR` 环境变量：sort / join 的中间结果写到 SSD 而非内存
- `POLARS_MAX_THREADS` 环境变量 + rayon 线程池：防止 CPU 争抢

## 示例

项目 `examples/` 目录包含 6 个示例：

1. **demo_01_filter_sort.yaml** — 基础筛选 + 排序
2. **demo_02_group_join.yaml** — 分组聚合 + join 维表
3. **demo_03_eager_cast.yaml** — Eager 模式 + 计算列 + 类型转换
4. **demo_04_streaming_union.yaml** — 流式处理 + union + 复杂筛选
5. **demo_05_multi_task.yaml** — 多任务编排 + 跨任务动态引用
6. **demo_06_large_file.yaml** — 大文件优化（50GB+ streaming + spill-to-disk）

运行示例：

```sh
cargo run -- examples/demo_01_filter_sort.yaml
cargo run -- examples/demo_02_group_join.yaml
```

## 运行测试

```sh
cargo test
```

## 项目结构

```
polars/
├── Cargo.toml
├── src/
│   ├── main.rs              # CLI 入口
│   ├── config.rs            # YAML 结构体定义
│   ├── context.rs           # 运行时数据集注册表
│   ├── error.rs             # 错误类型
│   ├── executor.rs          # 执行引擎
│   ├── types.rs             # 类型映射
│   └── operations/
│       ├── mod.rs           # 操作分发
│       ├── read.rs          # CSV 读取
│       ├── filter.rs        # 条件筛选
│       ├── sort.rs          # 排序
│       ├── group_by.rs      # 分组聚合
│       ├── join.rs          # 表连接
│       ├── union.rs         # 纵向合并
│       ├── cast.rs          # 类型转换
│       ├── with_columns.rs  # 计算列
│       └── write.rs         # CSV 输出
├── examples/                # YAML 配置示例
└── tests/                   # 集成测试
    └── fixtures/            # 测试用 CSV 数据
```

## 依赖

- **Rust** ≥ 1.95
- **Polars** 0.46（CSV / Lazy / Streaming / 类型系统）
- **serde_yaml** YAML 解析
- **clap** CLI 参数解析
