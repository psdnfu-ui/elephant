---
name: elephant
description: Build and run YAML-driven CSV data processing pipelines using elephant CLI. Use when the user needs to read, filter, deduplicate, sort, group, join, transform, or write CSV data with declarative pipeline configs.
---

# Elephant — 流水线级分片引擎（v0.14.0）

`elephant` 是 YAML 驱动的 CSV 数据处理流水线，基于 Rust + Polars 0.46。
仅支持 Streaming 流式模式，内存恒定不随数据量增长。

## 核心架构（v0.13.0+）

```
入口: read → hash/equal 分片 → ≤1024 Parquet 文件
中间: 所有算子逐文件独立执行（par_iter，只读不改写）
出口: write → scan_parquet(*) → concat → sink_parquet
```

- 无 shard/merge/shuffle 开销
- 内存峰值 = 最大单分片
- 临时文件统一管理：`{temp_dir}/elephant_{pid}/`
- 16 种操作 + collect 重新分片（shard_by）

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
./bump-version.sh patch    # bug 修复 (12 文件同步)
./bump-version.sh minor    # 功能变更
./commit-release.sh "feat: xxx"  # git add + commit + tag + push
```

## YAML 示例

```yaml
version: "1.0"
pipeline:
  - operation: "read"
    source: { type: "csv", path: "data/input.csv" }
    alias: "src"
  - operation: "filter"
    conditions: [{ column: "amount", op: "gt", value: 0 }]
  - operation: "group_by"
    group_columns: ["category"]
    aggregations:
      - { column: "amount", function: "sum", alias: "total" }
  - operation: "write"
    target: { type: "csv", path: "output/result.csv" }
execution:
  n_threads: 8
  shard_size_mb: 128
  log_level: "info"
  temp_dir: "/data/elephant_tmp"
```

## collect 重新分片（v0.13.0+）

```yaml
# 按字段 hash 重新分片
- operation: "collect"
  shard_by: ["region", "category"]

# 整行 hash 分片
- operation: "collect"
  shard_by: []

# 惰性标记（不重新分片）
- operation: "collect"
```

## 操作速查

| 操作 | 关键字段 |
|------|----------|
| read | source, alias, glob, compression |
| collect | directories, shard_by, add_source_column |
| filter | conditions, logic |
| sort | by, limit, order |
| dedup | subset, keep |
| sample | n/fraction, seed |
| group_by | group_columns, aggregations |
| group_apply | group_columns, pipeline |
| join | left, right, on/how, left_on/right_on |
| union | inputs |
| cast | columns, strict |
| with_columns | expressions, value |
| transform | transforms/actions (13 种动作) |
| write | target, select_columns |
| rename | columns |
| fill_null | columns, value, strategy |

聚合函数: sum/mean/min/max/count/first/last/n_unique/std/var/median/quantile
筛选操作符: eq/neq/gt/gte/lt/lte/between/isin/contains/startswith/endswith/regex
Transform 动作: md5/sha256/uppercase/lowercase/trim/replace/substring/concat/if_else/switch/format/split/explode
