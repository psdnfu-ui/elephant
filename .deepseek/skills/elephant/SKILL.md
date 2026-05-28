---
name: elephant
description: Build and run YAML-driven CSV data processing pipelines using elephant CLI. Use when the user needs to read, filter, deduplicate, sort, group, join, transform, or write CSV data with declarative pipeline configs.
---

# Elephant — Arrow 数据处理流水线引擎（v0.15.4）

`elephant` 是 YAML 驱动的 CSV/Parquet 数据处理流水线，基于 Rust + Arrow 54 + Parquet 54 + Rayon。

## 架构：shard → merge

```
read → shard 输出 (16MB/分片)
filter/sort/dedup/sample/cast/rename → par_iter 并行 + 透传 shard
union → 读取→合并→re-shard
join → hash 对齐→par_iter 分块→re-shard
collect → re-shard
write → merge 输出

执行器不参与 FileSet 编排，算子内部自管理
```

## 16 种操作

| 操作 | 状态 | 并行 | shard 行为 |
|------|------|------|-----------|
| read | ✅ | — | 输出 shard |
| write | ✅ | — | merge 输出 |
| filter | ✅ | par_iter | 透传 |
| sort | ✅ | par_iter | 透传 |
| dedup | ✅ | par_iter | 透传 |
| sample | ✅ | par_iter | 透传 |
| cast | ✅ | par_iter | 透传 |
| rename | ✅ | par_iter | 透传 |
| union | ✅ | re-shard | re-shard |
| join | ✅ | hash+par | re-shard |
| collect | ✅ | — | re-shard |
| fill_null | 🔶 | — | 透传 |
| with_columns | 🔶 | — | 透传 |
| transform | 🔶 | — | 透传 |
| group_by | 🔶 | — | 透传 |
| group_apply | 🔶 | — | 透传 |

## 默认配置

```yaml
execution:
  shard_size_mb: 16    # 分片大小
  n_threads: 4         # 并行线程数
```

## 开发命令

```sh
cargo check       # 编译检查
cargo test -- --test-threads=1  # 运行 21 个测试
cargo clippy      # 代码检查
```

## 版本管理

```sh
./bump-version.sh patch
./commit-release.sh "v0.x.y: description"
```
