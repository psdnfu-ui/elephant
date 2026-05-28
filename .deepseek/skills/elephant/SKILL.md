---
name: elephant
description: Build and run YAML-driven CSV data processing pipelines using elephant CLI. Use when the user needs to read, filter, deduplicate, sort, group, join, transform, or write CSV data with declarative pipeline configs.
---

# Elephant — 流式分片流水线引擎（v0.15.1）

`elephant` 是 YAML 驱动的 CSV 数据处理流水线，基于 Rust + Polars 0.46。
仅支持 Streaming 流式模式，内存恒定不随数据量增长。

## 核心架构

```
入口: read → always sink_parquet → hash 分片 → ≤1024 Parquet 文件
中间: 所有算子 par_iter 逐文件独立执行
出口: write → scan_parquet(*) → concat → sink_parquet
```

- hash_shard 始终走 streaming sink_parquet，消除 CSV 直接 OOM
- 内存峰值 = 最大单分片
- 支持 input_columns / output_columns 双向列裁剪
- join 配对优化：双方同 shard_key 时逐对 join，避免全量 hash

## 子命令

```sh
elephant run <YAML_FILE>                  # 运行流水线
elephant run <YAML_FILE> --dry-run        # 仅验证配置
elephant run <YAML_FILE> --shard-concurrency 16  # 限制打开的分片文件数
elephant create                            # 生成样例 pipeline.yaml
elephant create -t <模板> -o out.yaml      # 按场景模板创建
elephant help                              # YAML 配置参考
```

## 版本管理

```sh
./bump-version.sh patch    # bug 修复
./bump-version.sh minor    # 功能变更
./bump-version.sh major    # 架构变更
./commit-release.sh "v0.x.y: xxx"  # git add + commit + tag + push
```

## YAML 示例

### 基本流水线
```yaml
version: "1.0"
pipeline:
  - operation: "read"
    source: { type: "csv", path: "data/input.csv" }
    alias: "src"
  - operation: "filter"
    input_columns: ["amount", "category"]   # 输入列裁剪
    conditions: [{ column: "amount", op: "gt", value: 0 }]
  - operation: "group_by"
    group_columns: ["category"]
    aggregations:
      - { column: "amount", function: "sum", alias: "total" }
    output_columns: ["category", "total"]   # 输出列裁剪
  - operation: "write"
    target: { type: "csv", path: "output/result.csv" }
execution:
  n_threads: 8
  shard_size_mb: 128
  log_level: "info"
```

### 配对 join（v0.15.0）
```yaml
# 两个数据集按相同 key hash 分片后，join 自动逐对执行
pipeline:
  - operation: "read"
    source: { type: "csv", path: "orders.csv" }
    alias: "orders"
    shard_by: ["user_id"]
  - operation: "read"
    source: { type: "csv", path: "users.csv" }
    alias: "users"
    shard_by: ["user_id"]
  - operation: "join"
    left: "orders"
    right: { dataset: "users" }
    on: ["user_id"]
    how: "inner"
```

### with_columns 表达式（v0.16.0）
```yaml
- operation: "with_columns"
  expressions:
    - alias: "discount"
      expression: "price * 0.1"         # 算术表达式
    - alias: "neg"
      expression: "-amount"             # 一元负号
    - alias: "label"
      expression: 'col_a + "_suffix"'   # 字符串拼接
```

## 操作速查

| 操作 | 关键字段 |
|------|----------|
| read | source, alias, glob, compression, shard_by |
| collect | directories, shard_by, add_source_column |
| filter | conditions, logic, input_columns, output_columns |
| sort | by, limit, order |
| dedup | subset, keep, dedup_method |
| sample | n/fraction, seed, with_replacement |
| group_by | group_columns, aggregations |
| group_apply | group_columns, pipeline, parallel, on_error |
| join | left, right, on/how, left_on/right_on, suffix |
| union | inputs, with |
| cast | columns, strict |
| with_columns | expressions, value (支持 +-*/ 和字符串拼接) |
| transform | transforms/actions (15 种动作) |
| write | target, input_columns, output_types |
| rename | rename_map |
| fill_null | fill_values, fill_value |

通用字段: `input_columns`（算前裁剪）, `output_columns`（算后裁剪）

聚合函数: sum/mean/min/max/count/first/last/n_unique/std/var/median/quantile
筛选操作符: eq/neq/gt/gte/lt/lte/between/isin/contains/startswith/endswith/regex
Transform 动作: md5/sha256/uppercase/lowercase/trim/replace/substring/concat/if_else/switch/format/split/regex_extract/explode
