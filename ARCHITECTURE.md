# Elephant — 项目架构与优化指南

> YAML 驱动的 CSV 数据处理流水线，基于 Rust + Polars（v0.46）。
>
> 编译产物：`elephant` 二进制，提供 `run` / `create` / `help` / `remote` 子命令。

---

## 1. 项目结构

```
.
├── Cargo.toml                    # workspace 根：elephant CLI 二进制包
├── README.md                     # 快速开始指南
├── YAML_REFERENCE.md             # YAML 配置参考文档
├── ARCHITECTURE.md               # 本文档
├── AUDIT.md                      # 代码审计报告
├── pipeline.yaml                 # create 命令的默认输出路径
├── examples/                     # 16 个示例 YAML 配置
│   ├── demo_01_filter_sort.yaml
│   ├── demo_02_group_join.yaml
│   ├── demo_03_eager_cast.yaml
│   ├── demo_04_streaming_union.yaml
│   ├── demo_05_multi_task.yaml
│   ├── demo_06_large_file.yaml
│   ├── demo_all_ops.yaml
│   ├── demo_collect.yaml
│   ├── demo_decompress.yaml
│   ├── demo_glob_align.yaml
│   ├── demo_group_apply.yaml
│   ├── demo_no_temp.yaml
│   ├── demo_read_dataset.yaml
│   ├── demo_sample.yaml          # 按行取样
│   ├── demo_sample_frac.yaml     # 按比例取样
│   └── demo_temp_files.yaml      # 临时文件模式
│
├── elephant-interface/           # 接口层：config / error / types / traits / storage trait
│   └── src/
│       ├── lib.rs
│       ├── config.rs             # YAML 类型定义 + serde 反序列化
│       ├── error.rs              # 错误类型（thiserror）
│       ├── types.rs              # YAML 类型名 ↔ Polars DataType 映射
│       ├── storage.rs            # StorageBackend trait 定义
│       └── traits/
│
├── elephant-storage/             # 存储层：CSV/MySQL/SFTP 读写、压缩解压、加密
│   └── src/
│       ├── lib.rs
│       ├── crypto.rs             # AES-256-GCM 密码加密
│       ├── decompress.rs         # tar/zip/zstd 解压
│       ├── remote.rs             # SFTP/FTP/MySQL 远程连接
│       └── remote_io.rs          # 远程文件 IO
│
├── elephant-context/             # 上下文层：默认 Context + Logger
│   └── src/
│       ├── lib.rs
│       └── context.rs            # 运行时数据集注册中心 + 临时文件管理 + 日志
│
├── elephant-ops/                 # 操作层：16 个操作实现（共享代码）
│   └── src/
│       ├── lib.rs
│       └── operations/
│           ├── mod.rs            # 操作分发 + OpRegistry
│           ├── read.rs           # 读 CSV / MySQL（本地 / 远程 / glob / 压缩）
│           ├── collect.rs        # 跨目录按文件名合并
│           ├── filter.rs         # 条件筛选（12 种操作符 + AND/OR）
│           ├── dedup.rs          # 按列去重
│           ├── sample.rs         # 随机取样（按行数/比例）
│           ├── sort.rs           # 多列排序
│           ├── group_by.rs       # 分组聚合（12 种聚合函数）
│           ├── group_apply.rs    # 分组子 pipeline
│           ├── join.rs           # 表连接（left/inner/outer/cross）
│           ├── union.rs          # 纵向合并多数据集
│           ├── cast.rs           # 列类型转换
│           ├── with_columns.rs   # 计算列（算术表达式）
│           ├── transform.rs      # 列变换（14 种动作）
│           ├── write.rs          # 输出 CSV / MySQL / bash
│           ├── rename.rs         # 列重命名
│           └── fill_null.rs      # 空值填充
│
├── elephant-core/                # 引擎层：context / executor / merge / shard / shuffle
│   └── src/
│       ├── lib.rs
│       ├── context.rs            # 运行时上下文
│       ├── executor.rs           # 执行引擎（单/多 pipeline、进度条）
│       ├── merge/                # 文件合并模块
│       ├── shard/                # 分片模块
│       │   ├── mod.rs            # 分片调度（Streaming → Eager fallback 三级）
│       │   ├── sharder.rs        # DataFrame 逐行/逐 hash 分片
│       │   └── streaming_sharder.rs  # 🆕 Streaming 两阶段分片（sink_csv → scan → shard → merge）
│       └── shuffle/              # 数据洗牌模块
│
├── elephant-cli/                 # CLI 入口
│   └── src/
│       └── main.rs               # clap CLI：run / create / help / remote
│
├── tests/                        # 顶层集成测试
│   ├── integration.rs            # 15 个集成测试（旧版兼容）
│   └── fixtures/                 # 测试用 CSV
│
└── output/                       # 默认输出目录
```

---

## 2. 已实现的 16 种操作

| # | 操作名 | 功能 | 关键字段 |
|---|--------|------|----------|
| 1 | `read` | 从 CSV / MySQL 读取数据 | `source`, `dataset`, `alias`, `schema` |
| 2 | `collect` | 跨目录同名文件合并，添加 `_source_file` 列 | `directories`, `alias` |
| 3 | `filter` | 条件筛选（12 种操作符 + AND/OR） | `conditions`, `logic` |
| 4 | `dedup` | 按列去重 | `subset`, `keep` |
| 5 | `sample` | 随机取样（按行数/比例） | `n` / `fraction`, `seed`, `with_replacement` |
| 6 | `sort` | 多列排序 | `by`, `limit`, `order` |
| 7 | `group_by` | 分组聚合（12 种聚合函数） | `group_columns`, `aggregations` |
| 8 | `group_apply` | 分组子 pipeline（并行、容错） | `group_columns`, `pipeline`, `parallel` |
| 9 | `join` | 表连接（left/inner/outer/cross） | `left`, `right`, `how`, `on` |
| 10 | `union` | 纵向合并多数据集（自动去重） | `inputs`, `input` |
| 11 | `cast` | 类型转换 | `columns`, `strict` |
| 12 | `with_columns` | 计算列（算术表达式 + 常量值） | `expressions`, `value` |
| 13 | `transform` | 列变换（14 种动作 + 多动作管道） | `transforms` / `actions` |
| 14 | `write` | 输出到 CSV / MySQL / bash | `target`, `select_columns`, `output_types` |
| 15 | `rename` | 列重命名 | `columns` |
| 16 | `fill_null` | 空值填充（常量 / 策略） | `columns`, `value`, `strategy` |

---

## 3. 核心架构

```
YAML 文件
    │
    ▼
elephant-interface/config.rs ─── serde_yaml 反序列化 → PipelineConfig
    │
    ▼
elephant-core/executor.rs ─── run_pipeline()
    │
    ├─ 单 pipeline 模式：run_single_pipeline()
    └─ 多任务模式：   run_multi_task()
          │
          ▼
    execute_steps()
          │
          ├─ for each step:
          │     elephant-ops/operations::execute_step(step, ctx)
          │     ctx.dump_last_to_temp()    ← 仅 use_temp_files=true
          │
          ▼
    ctx.cleanup_temp_files()               ← 总是调用（成功/失败）
```

### 3.1 数据集存储模型

```
Context {
    datasets: HashMap<String, Dataset>     // 命名数据集
    last_output: Option<Dataset>           // 上一步输出（隐式链）
    last_alias: Option<String>             // 跟踪最近别名
    task_outputs: HashMap<...>             // 跨任务引用
    temp_files: Vec<PathBuf>               // 临时文件注册
    temp_workspace: Option<PathBuf>        // 临时目录
    step_counter: usize                    // 步骤序号
}
```

### 3.2 Dataset 枚举

```rust
pub enum Dataset {
    Eager(DataFrame),     // 内存中的 DataFrame
    Lazy(LazyFrame),      // 延迟查询计划（或指向临时 CSV 的 LazyFileReader）
}
```

### 3.3 Streaming 统一执行模型（v0.11.2+）

elephant 统一使用 Polars Streaming 引擎，内存恒定不随数据量增长。

```
对于 stateful 算子（dedup / group_by / group_apply / join / sort / union）:

  LazyFrame（流式）
      │
      ▼
  ┌─ Phase 1: Sink to Parquet shards ────────────┐
  │  lf.with_streaming(true)                      │
  │    .sink_csv("stream_sink.csv")          │
  └───────────────────────────────────────────────┘
      │
      ▼
  ┌─ Phase 2: Parallel execute shards ───────────┐
  │  par_iter: scan_parquet → op → collect       │
  └───────────────────────────────────────────────┘
      │
      ▼
  ┌─ Phase 3: Merge ─────────────────────────────┐
  │  concat / re-aggregate / sorted_merge         │
  └───────────────────────────────────────────────┘

对于 stateless 算子（filter / cast / transform / rename / fill_null / sample / with_columns）:
  直接走 Polars streaming 引擎，无额外分片开销。
```

| 阶段 | 说明 | 内存 |
|------|------|------|
| Sink | 流式写出 N 个 Parquet 分片 | 恒定（streaming 逐块写入） |
| Parallel | Rayon 并行读取分片执行算子 | 每分片 = 1/N 原始数据 |
| Merge | concat / re-aggregate | 合并后结果（通常远小于原始数据） |

---

## 4. 新增特性详解

### 4.1 sample — 随机取样

**YAML 语法：**

```yaml
# 方式一：按行数取样
- operation: "sample"
  input: "src"
  n: 100                    # 必填（与 fraction 二选一）
  seed: 42                  # 可选：固定种子
  # with_replacement: false  # 可选：放回取样

# 方式二：按比例取样
- operation: "sample"
  fraction: 0.1             # 取 10%
  seed: 7
```

**实现要点：**

- **Streaming 模式**：通过 `with_row_index` + `hash(seed)` 生成伪随机列 → 排序 → limit → drop 辅助列，保证可重现
- **`with_replacement=true`**：streaming 模式下暂不支持
- **seed 行为**：相同输入 + 相同 seed 保证可重现

**字段一览：**

| 字段 | 类型 | 默认 | 说明 |
|------|------|------|------|
| `n` | int | — | 取样行数（与 fraction 二选一） |
| `fraction` | float | — | 取样比例 0.0~1.0（与 n 二选一） |
| `seed` | int | — | 随机种子，相同输入+种子结果可重现 |
| `with_replacement` | bool | false | 是否带放回取样 |
| `shuffle` | bool | false | 是否额外打乱 |

### 4.2 use_temp_files — 中间结果临时文件

**YAML 语法：**

```yaml
execution:
  use_temp_files: true       # 开启逐步物化到磁盘
  temp_dir: "/ssd/tmp"       # 可选：指定临时目录
```

**运行效果：**

```
管道: temp_files_test
   读取 10 行，6 列
   临时文件: /tmp/polars_pipe_113499/step_001.csv (10 行)
   临时文件: /tmp/polars_pipe_113499/step_002.csv (10 行)
   ...
  清理 5 个临时文件: /tmp/polars_pipe_113499
✓ 成功完成
```

**实现要点：**

| 环节 | 行为 |
|------|------|
| 每步执行后 | 将 `last_output` 物化到临时 CSV，替换为指向该文件的 `LazyFrame` |
| `last_output` 更新 | 原 `DataFrame` 被 drop → Rust 立即回收内存 |
| 下一步读取 | `resolve_input()` 返回的 `LazyFrame` 从临时 CSV 延迟读取 |
| 管道结束时 | `cleanup_temp_files()` 递归删除整个临时目录 |
| 异常路径 | 即使步骤失败，`run_single_pipeline` / `run_multi_task` 在返回前保证清理 |

**适用场景：**

- 处理超出内存的数据集
- 管线步骤多，中间数据量大
- 在内存受限环境（CI/CD、容器）运行

### 4.3 collect — 跨目录同名文件合并

遍历多个目录，按文件名匹配合并，添加 `_source_file` 列。配合 `dedup` + `group_apply` 实现去重和按文件名输出。

### 4.4 group_apply — 分组子 pipeline

对每个分组独立执行子 pipeline，支持并行处理和容错策略。

### 4.5 rename — 列重命名

批量重命名列，支持直接映射。

### 4.6 fill_null — 空值填充

按常量值或策略（forward/backward/mean 等）填充空值。

---

## 5. 优化建议与最佳实践

### 5.1 内存优化

| 策略 | 配置 | 效果 |
|------|------|------|
| 中间结果落盘 | `use_temp_files: true` | 每步释放内存，峰值内存 ≈ 单步最大值 |
| Polars spill-to-disk | `temp_dir: "/ssd/tmp"` | 排序/join 溢出到 SSD |
| 低内存模式 | `low_memory: true` | 分批读取 CSV，减少峰值 |
| 控制并行度 | `n_threads: 4` | 控制 Rayon 并行度 |
| 分片并行 | 自动（stateful 算子触发） | 两阶段 sink_csv → scan → shard → merge |

**大文件推荐组合：**

```yaml
execution:
  use_temp_files: true
  temp_dir: "/ssd/tmp"
  low_memory: true
  n_threads: 8
  read_chunk_size: 250000
```

### 5.2 输出优化

| 技巧 | 说明 |
|------|------|
| `select_columns` | write 时只输出需要的列，减少文件体积 |
| `output_types` | write 时 cast 为紧凑类型（如 f32 替代 f64） |
| `has_header: false` | 纯数据场景可省去表头 |
| bash 模式 | 可直接将结果传给下游脚本/程序 |

### 5.3 性能优化

| 策略 | 配置 |
|------|------|
| 增大读取块 | `read_chunk_size: 500000`（减少 IO 次数） |
| 使用 SSD | `temp_dir: "/ssd"`（大幅提升排序/join 速度） |
| 提前过滤 | 将 `filter` 和 `sample` 放在管线前面，减少后续处理量 |
| 分片调优 | `n_threads` 控制分片数（每线程一个分片），`use_temp_files` 配合释放内存 |

### 5.4 可重现性

| 场景 | 建议 |
|------|------|
| 取样需要可重现 | 给 `sample` 设置固定 `seed`，相同输入+seed 结果可重现 |
| 调试阶段 | 加 `log_file: "pipeline.log"` + `log_level: "debug"` |

### 5.5 多任务编排

```yaml
tasks:
  - name: "清洗"
    pipeline: [...]

  - name: "聚合"
    pipeline:
      - operation: "group_by"
        input: "清洗_output"       # 自动引用上一步输出
        ...

  - name: "导出"
    pipeline:
      - operation: "join"
        right:
          task_output: "聚合:grouped"  # 显式引用
      - operation: "write"
        target: { type: "csv", path: "output/final.csv" }
```

### 5.6 已知限制与改进方向

| 项目 | 现状 | 改进方向 |
|------|------|----------|
| 输入格式 | CSV + MySQL | 支持 Parquet、JSON |
| sample 放回取样 | streaming 模式暂不支持 | 后续版本实现 reservoir sampling |
| 临时文件 | 仅 CSV 物化 | 支持 Parquet（列存，读更快） |
| 类型推断 | 重读 CSV 时靠 Polars 推断 | 保持原始 schema 到临时文件 |
| 进度反馈 | 仅行数 + 耗时 | 增加内存使用量提示 |

---

## 6. 快速参考卡片

### 安装与运行

```sh
cargo build --release
./target/release/elephant run config.yaml
./target/release/elephant create          # 生成样例
./target/release/elephant help            # 查看帮助
```

### 最小可运行配置

```yaml
version: "1.0"
pipeline:
  - operation: "read"
    source: { type: "csv", path: "data.csv" }
    alias: "src"
  - operation: "write"
    input: "src"
    target: { type: "csv", path: "output/out.csv" }
```

### 典型数据处理链路

```
read → filter → sample → sort → group_by → join → cast → with_columns → transform → write
```

---

## 7. 示例配置对照表

| 示例文件 | 操作覆盖 | 特点 |
|----------|----------|------|
| `demo_01_filter_sort.yaml` | read, filter, sort, write | 基础链路 |
| `demo_02_group_join.yaml` | read, group_by, join, write | 聚合+连接 |
| `demo_03_eager_cast.yaml` | read, cast, write | 类型转换 |
| `demo_04_streaming_union.yaml` | read, union, write | 合并+流式 |
| `demo_05_multi_task.yaml` | 多任务编排 | 跨任务引用 |
| `demo_06_large_file.yaml` | read, filter, sort, sample, write | 大文件优化 |
| `demo_all_ops.yaml` | 全部 16 种操作 | 完整链路 |
| `demo_collect.yaml` | collect, dedup, group_apply | 跨目录合并 |
| `demo_decompress.yaml` | read (压缩解压) | tar.gz 解压 |
| `demo_glob_align.yaml` | read (glob + 列对齐) | 通配符+列对齐 |
| `demo_group_apply.yaml` | group_apply | 分组子 pipeline |
| `demo_read_dataset.yaml` | read (datasets 段) | datasets 预声明 |
| `demo_sample.yaml` | sample (按行) | 随机取样 |
| `demo_sample_frac.yaml` | sample (按比例) | 比例取样 |
| `demo_temp_files.yaml` | 完整链路+临时文件 | 内存优化 |
| `demo_no_temp.yaml` | 对照：无临时文件 | 对照实验 |

---

> 生成日期：2026-05-27
> 项目版本：0.10.0
> Rust edition：2024
> Polars 依赖：0.46
