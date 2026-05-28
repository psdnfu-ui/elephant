# Elephant — 项目架构与优化指南

> YAML 驱动的 CSV/Parquet 数据处理流水线，基于 Rust + Arrow 54 + Parquet 54 + Rayon。
>
> 编译产物：`elephant` 二进制。

---

## 1. 项目结构（8 子项目）

```
elephant-common/     # 基础类型 (error / types / FileSet)
elephant-config/     # YAML 配置类型与解析
elephant-logger/     # PipelineLogger + Logger
elephant-context/    # Context / Dataset / ExecutionContext
elephant-storage/    # CSV/Parquet I/O + 加密 + 远程
elephant-ops/        # 16 个操作 (Operation trait + OpRegistry)
elephant-executor/   # 执行引擎 (executor / hash_shard / memory)
elephant-cli/        # CLI 入口 (main.rs / cli.rs / template.rs)
```

---

## 2. 算子并行模型：shard → merge

### 2.1 核心设计

```
┌─────────────────────────────────────────────────────────────┐
│                      Pipeline 数据流                         │
├─────────┬─────────┬─────────┬─────────┬─────────┬──────────┤
│  read   │  filter │  sort   │  cast   │ collect │  write   │
│  ↓      │  ↓      │  ↓      │  ↓      │  ↓      │  ↓       │
│ shard   │ par_iter│ par_iter│ par_iter│  merge  │  merge   │
│  输出   │ 接收    │ 接收    │ 接收    │ + shard │  输出    │
│  N 分片 │ N 分片  │ N 分片  │ N 分片  │  M 分片 │          │
└─────────┴─────────┴─────────┴─────────┴─────────┴──────────┘
```

**规则：**
1. 最小原子为**算子**，每个算子独立执行
2. `read` 输出 N 个分片（shard），存入 FileSet
3. **中间算子**（filter/sort/dedup/sample/cast/rename/union 等）接收上层 shard 信息，内部通过 `rayon::par_iter` 并行处理
4. `collect` 负责数据收集合并（merge），合并后重新分片传递给下游
5. `write` 接收分片 → 合并 → 输出为最终文件

### 2.2 算子分类

| 类型 | 算子 | 并行策略 | shard 行为 |
|------|------|---------|-----------|
| **入口** | `read` | 单线程读取，输出分片 | **输出 shard** |
| **中间** | `filter` | `rayon::par_iter` 按 shard 并行过滤 | **透传 shard** |
| | `sort` | 每个 shard 独立排序 | **透传 shard** |
| | `dedup` | 每个 shard 独立去重 | **透传 shard** |
| | `sample` | 每个 shard 独立取样 | **透传 shard** |
| | `cast` | 每个 shard 独立转换 | **透传 shard** |
| | `rename` | 每个 shard 独立重命名 | **透传 shard** |
| | `union` | 合并多个输入 → 单 batch | **透传 shard** |
| | `fill_null` | 每个 shard 独立填充 | **透传 shard** |
| | `with_columns` | 每个 shard 独立计算 | **透传 shard** |
| | `transform` | 每个 shard 独立变换 | **透传 shard** |
| | `group_by` | 每个 shard 独立聚合 | **透传 shard** |
| | `group_apply` | 每个 shard 独立子 pipeline | **透传 shard** |
| | `join` | 单线程 hash join | **透传 shard** |
| **汇聚** | `collect` | 合并上游分片 + 重新分片 | **merge → shard** |
| **出口** | `write` | 合并所有分片 → 输出 | **merge 输出** |

### 2.3 数据流示例

```yaml
# shard_size: 64MB → read 输出 3 个 shard
pipeline:
  - operation: read     # → FileSet: [shard_0.parquet, shard_1.parquet, shard_2.parquet]
  - operation: filter   # → par_iter: 3 线程各自过滤, 透传 3 shard
  - operation: sort     # → par_iter: 3 线程各自排序, 透传 3 shard
  - operation: collect  # → merge 3 shard → sort → re-shard → 2 shard
  - operation: write    # → merge 2 shard → 输出 1 个 CSV
```

---

## 3. 算子详解

### 3.1 read — 数据入口（shard 输出）

**流程**: 读取文件 → 根据 `shard_size` 切分为 N 个分片 → 输出 `FileSet { files: [part_0.parquet..], shard_key }`

| 配置 | 说明 |
|------|------|
| `path` | 文件路径（支持 .csv / .parquet） |
| `glob: true` | 通配符读取多个文件 |
| `has_header: false` | 无表头模式（配合 `column_names`） |
| `separator` | 分隔符（默认 `,`，可设 `\|` 等） |
| `shard_by` | 分片键（hash 后写入对应 FileSet 分片） |

### 3.2 write — 数据出口（merge 输出）

**流程**: 接收上游 FileSet → merge 所有分片 → 输出为最终文件

| 配置 | 说明 |
|------|------|
| `path` | 输出路径（.csv / .parquet） |
| `input_columns` | 输出列裁剪 |
| `output_columns` | 输出列筛选 |
| `output_types` | 输出类型指定 |

### 3.3 中间算子（shard 接收 → par_iter → shard 透传）

所有中间算子遵循相同处理模板：

```
输入: FileSet { files: [shard_0..shard_N] }
  → files.par_iter().map(process_one_shard)
  → 输出: FileSet { 相同的 shard_key 元数据 }
```

| # | 算子 | 状态 | 功能 | 透传 shard |
|---|------|------|------|-----------|
| 3 | `filter` | ✅ | 条件筛选：eq/neq/gt/lt/gte/lte/contains/startswith/endswith/AND/OR | ✅ |
| 4 | `sort` | ✅ | 多列排序：支持降序/升序/limit/offset | ✅ |
| 5 | `dedup` | ✅ | 按列去重：支持 subset 指定去重列 | ✅ |
| 6 | `sample` | ✅ | 随机取样：按行数 `n` 或比例 `fraction` | ✅ |
| 7 | `cast` | ✅ | 类型转换：i64/f64/str/bool/date32/datetime | ✅ |
| 8 | `rename` | ✅ | 列重命名：`columns: { old: new }` 映射 | ✅ |
| 9 | `union` | ✅ | 纵向合并：`input` + `inputs` 多源合并 | ✅ |
| 10 | `fill_null` | 🔶 | 空值填充：按策略或指定值填充 | ✅ |
| 11 | `with_columns` | 🔶 | 计算列：算术表达式生成新列 | ✅ |
| 12 | `transform` | 🔶 | 列变换：uppercase/lowercase/replace/extract/substring 等 15 种 | ✅ |
| 13 | `group_by` | 🔶 | 分组聚合：sum/count/avg/min/max/first/last 等 12 种 | ✅ |
| 14 | `group_apply` | 🔶 | 分组子 pipeline：对每个分组独立执行子步骤 | ✅ |
| 15 | `join` | 🔶 | 表连接：left/inner/outer/cross | ✅ |

### 3.4 collect — 汇聚节点（merge → re-shard）

**流程**: 接收上游所有分片 → merge 为单数据集 → 排序（可选）→ 按新 shard_size 重新分片 → 输出 FileSet

| 配置 | 说明 |
|------|------|
| `by` | 合并后排序（可选） |
| `shard_by` | 重新分片键（可选） |

### 3.5 算子状态总览

| # | 操作 | 状态 | 类型 | shard 行为 |
|---|------|------|------|-----------|
| 1 | `read` | ✅ | 入口 | **输出 shard** |
| 2 | `write` | ✅ | 出口 | **merge 输出** |
| 3 | `filter` | ✅ | 中间 | 透传 shard |
| 4 | `sort` | ✅ | 中间 | 透传 shard |
| 5 | `dedup` | ✅ | 中间 | 透传 shard |
| 6 | `sample` | ✅ | 中间 | 透传 shard |
| 7 | `cast` | ✅ | 中间 | 透传 shard |
| 8 | `rename` | ✅ | 中间 | 透传 shard |
| 9 | `union` | ✅ | 中间 | 透传 shard |
| 10 | `fill_null` | 🔶 | 中间 | 透传 shard |
| 11 | `with_columns` | 🔶 | 中间 | 透传 shard |
| 12 | `transform` | 🔶 | 中间 | 透传 shard |
| 13 | `group_by` | 🔶 | 中间 | 透传 shard |
| 14 | `group_apply` | 🔶 | 中间 | 透传 shard |
| 15 | `join` | 🔶 | 中间 | 透传 shard |
| 16 | `collect` | 🔶 | 汇聚 | **merge → shard** |

---

## 4. 技术栈

| 组件 | 实现 |
|------|------|
| 数据引擎 | Arrow 54 |
| 列存格式 | Parquet 54 |
| 并行计算 | Rayon (`par_iter`) |
| CSV I/O | `arrow::csv` |
| 类型系统 | `arrow::datatypes::DataType` |
| 分片 | `FileSet` (shard_key 元数据) |
| 内存管理 | 手动 `RecordBatch` + `memory.rs` 预估 |

## 5. 依赖图

```
elephant-common (基础)
    ↑
elephant-config (YAML)
    ↑
elephant-storage + elephant-logger + elephant-context
    ↑
elephant-ops (16 操作, shard→merge 架构)
    ↑
elephant-executor (引擎)
    ↑
elephant-cli (入口)
```
