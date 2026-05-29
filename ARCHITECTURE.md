# Elephant — 项目架构与优化指南

> YAML 驱动的 CSV/Parquet 数据处理流水线，基于 Rust + Arrow 54 + Parquet 54 + Rayon。
>
> 版本：v0.15.9

---

## 1. 项目结构（8 子项目）

```
elephant-common/     # 基础类型 (error / types / FileSet + 分片引擎)
elephant-config/     # YAML 配置类型与解析
elephant-logger/     # PipelineLogger + Logger
elephant-context/    # Context / Dataset / ExecutionContext
elephant-storage/    # CSV/Parquet I/O + 加密 + 远程
elephant-ops/        # 16 个操作 (Operation trait + OpRegistry)
elephant-executor/   # 执行引擎（最小化，不参与 FileSet 编排）
elephant-cli/        # CLI 入口 (main.rs / cli.rs / template.rs)
```

---

## 2. 算子并行模型：shard → merge

### 2.1 核心设计

```
┌──────────────────────────────────────────────────────────────┐
│                     Pipeline 数据流                           │
├──────────┬─────────┬─────────┬─────────┬─────────┬──────────┤
│  read    │  filter │  sort   │  join   │ collect │  write   │
│  ↓       │  ↓      │  ↓      │  ↓      │  ↓      │  ↓       │
│ shard    │par_iter │par_iter │hash+par │re-shard │  merge   │
│  输出    │ 透传    │ 透传    │  输出   │  输出   │  输出    │
└──────────┴─────────┴─────────┴─────────┴─────────┴──────────┘
```

**规则：**
1. 最小原子为**算子**，每个算子独立执行
2. `read` 输出 shard → FileSet（默认 16MB/分片）
3. **中间算子**内部检测 FileSet → `par_iter` 并行 → `write_shards` 透传
4. `join` 内部 hash 对齐 + `par_iter` 分块处理 + `write_shards` 透传
5. `collect` 只做 re-shard（不 merge）→ 透传
6. `write` 检测 FileSet → `read_all` merge → 输出
7. **执行器不参与 FileSet 编排**，只做顺序调度

### 2.2 算子分类

| 类型 | 算子 | 并行策略 | shard 行为 |
|------|------|---------|-----------|
| **入口** | `read` | 单线程读取 | **输出 shard** |
| **中间** | `filter` | `par_process` 并行过滤 | **透传 shard** |
| | `sort` | `par_process` 并行排序 | **透传 shard** |
| | `dedup` | `par_process` 并行去重 | **透传 shard** |
| | `sample` | `par_process` 并行取样 | **透传 shard** |
| | `cast` | `par_process` 并行转换 | **透传 shard** |
| | `rename` | `par_process` 并行重命名 | **透传 shard** |
| | `union` | 读取→合并→re-shard | **re-shard** |
| | `join` | hash 对齐→par_iter 分块→re-shard | **re-shard** |
| | `fill_null` | 存根 | 透传 |
| | `with_columns` | 存根 | 透传 |
| | `transform` | 存根 | 透传 |
| | `group_by` | 存根 | 透传 |
| | `group_apply` | 存根 | 透传 |
| **汇聚** | `collect` | 只做 re-shard | **re-shard** |
| **出口** | `write` | merge 输出 | **merge 输出** |

### 2.3 分片引擎（FileSet）

#### 写入分片

| 方法 | 用途 | 并行 |
|------|------|------|
| `write_shards(batches, shard_size, dir, prefix)` | 按行数均匀分片 | `into_par_iter` 并行写 |
| `write_hash_shards(batches, cols, n, dir, prefix)` | 按列 hash 分片 | hash 计算 + `into_par_iter` 并行写 |

#### 读取分片

| 方法 | 用途 |
|------|------|
| `read_one(path)` | 读取单个 Parquet |
| `par_read()` | 并行读取所有分片 |
| `read_all()` | 串行读取所有分片 |

#### 处理分片

| 方法 | 用途 |
|------|------|
| `par_process(f)` | 对每个分片并行处理 |
| `par_process_all(f)` | 对整个分片批量并行处理 |

### 2.4 默认配置

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `shard_size_mb` | 16 MB | 分片大小 |
| `n_threads` | 4 | 算子并行线程数 |

可在 YAML 配置中覆盖：
```yaml
execution:
  shard_size_mb: 32
  n_threads: 8
```

---

## 3. 算子详解

### 3.1 read — 数据入口（窗口化 shard 输出）

**两阶段处理**:
1. `collect_files()` — 收集所有输入文件路径（支持单文件 / glob 通配符 / 目录）
2. `process_windows()` — 按窗口批量读取 → 窗口满即 shard → 累积分片路径

**窗口大小** = `shard_size_mb × window_coefficient`（默认 16MB × 4.0 = 64MB）。
内存占用 O(窗口大小)，不受总数据量影响。

```
collect_files()           process_windows()
     │                          │
     │  [file_0, file_1, ...]   │
     │                          ▼
     │               ┌─────────────────────┐
     │               │ 读取文件 → 累积 batch │
     │               │ window_rows 满?      │
     │               │   YES → flush_window │
     │               │   → write_shards     │
     │               │   → 累积分片路径      │
     │               └─────────────────────┘
     │                          │
     └──────────────────────────┘
                                ▼
                    FileSet { shard_*.parquet }
```

**配置示例**:
```yaml
execution:
  shard_size_mb: 16          # 分片目标大小（MB）
  window_coefficient: 4.0    # 窗口系数，窗口 = 16MB × 4 = 64MB
```

### 3.2 write — 数据出口（merge 输出）

**流程**: `ctx.get_file_set(input)` → `read_all` merge → 输出

### 3.3 中间算子（FileSet → par_process → write_shards 透传）

```
输入: FileSet { files: [shard_0..shard_N] }
  → fs.par_process(process_one)
  → FileSet::write_shards(result, 16MB, temp, "op")
  → ctx.store_file_set(alias, fs)
```

| # | 算子 | 状态 | 功能 |
|---|------|------|------|
| 3 | `filter` | ✅ | eq/neq/gt/lt/gte/lte/contains/startswith/endswith |
| 4 | `sort` | ✅ | 降序/升序/limit |
| 5 | `dedup` | ✅ | 按列去重 |
| 6 | `sample` | ✅ | 行数/比例随机取样 |
| 7 | `cast` | ✅ | i64/f64/str/bool/date32 |
| 8 | `rename` | ✅ | `{ old: new }` 映射 |
| 9 | `union` | ✅ | 多源合并→concat→re-shard |
| 10 | `fill_null` | 🔶 | 存根 |
| 11 | `with_columns` | 🔶 | 存根 |
| 12 | `transform` | 🔶 | 存根 |
| 13 | `group_by` | 🔶 | 存根 |
| 14 | `group_apply` | 🔶 | 存根 |

### 3.4 join — hash 对齐 + 并行分块

**流程**:
```
1. 读取左表 (Dataset 或 FileSet)
2. 读取右表 (SourceOrRef 配置)
3. 两表 write_shards 对齐到相同分片数（取大的一方）
4. 构建右表 hash map
5. 左表按 n_threads 分块 → par_iter 并行 join
6. flatten 合并 → re-shard 输出
```

**约束**: 只支持单列 join，分片数取大的一方

### 3.5 collect — re-shard

**流程**: 读取输入 → `FileSet::write_shards` 重新分片 → 透传

### 3.6 算子状态总览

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
| 9 | `union` | ✅ | 中间 | re-shard |
| 10 | `fill_null` | 🔶 | 中间 | 透传 |
| 11 | `with_columns` | 🔶 | 中间 | 透传 |
| 12 | `transform` | 🔶 | 中间 | 透传 |
| 13 | `group_by` | 🔶 | 中间 | 透传 |
| 14 | `group_apply` | 🔶 | 中间 | 透传 |
| 15 | `join` | ✅ | 中间 | re-shard |
| 16 | `collect` | ✅ | 汇聚 | re-shard |

---

## 4. 技术栈

| 组件 | 实现 |
|------|------|
| 数据引擎 | Arrow 54 |
| 列存格式 | Parquet 54 |
| 并行计算 | Rayon (`par_iter`, `into_par_iter`) |
| Hash 分片 | `DefaultHasher` + 多列组合 |
| CSV I/O | `arrow::csv` |
| 分片 | `FileSet` (shard_key 元数据) |
| 默认分片 | 16 MB |
| 默认线程 | 4 |

## 5. 依赖图

```
elephant-common (基础类型 + FileSet 分片引擎)
    ↑
elephant-config (YAML 配置)
    ↑
elephant-storage + elephant-logger + elephant-context
    ↑
elephant-ops (16 操作, 算子内部 shard→merge)
    ↑
elephant-executor (引擎, 最小化)
    ↑
elephant-cli (入口)
```
