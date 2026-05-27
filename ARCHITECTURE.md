# Elephant — 项目架构与优化指南

> YAML 驱动的 CSV 数据处理流水线，基于 Rust + Polars（v0.46）。
>
> 编译产物：`elephant` 二进制，提供 `run` / `create` / `help` 三个子命令。

---

## 1. 项目结构

```
.
├── Cargo.toml              # 包名：elephant，lib 名：elephant_core
├── README.md               # 快速开始指南
├── YAML_REFERENCE.md       # 编译内置的 YAML 配置参考文档
├── pipeline.yaml           # create 命令的默认输出路径
├── examples/               # 11 个示例 YAML 配置
│   ├── demo_01_filter_sort.yaml
│   ├── demo_02_group_join.yaml
│   ├── demo_03_eager_cast.yaml
│   ├── demo_04_streaming_union.yaml
│   ├── demo_05_multi_task.yaml
│   ├── demo_06_large_file.yaml
│   ├── demo_all_ops.yaml
│   ├── demo_sample.yaml          # 按行取样
│   ├── demo_sample_frac.yaml     # 按比例取样
│   ├── demo_temp_files.yaml      # 临时文件模式
│   └── demo_no_temp.yaml         # 对照：无临时文件
├── src/
│   ├── main.rs              # CLI 入口（clap）
│   ├── lib.rs               # 库入口
│   ├── config.rs            # YAML 类型定义 + serde 反序列化
│   ├── context.rs           # 运行时数据集注册中心 + 临时文件管理
│   ├── executor.rs          # 执行引擎（单/多 pipeline、进度条）
│   ├── error.rs             # 错误类型（thiserror）
│   ├── types.rs             # YAML 类型名 ↔ Polars DataType 映射
│   └── operations/          # 12 个操作模块
│       ├── mod.rs           # 操作分发
│       ├── read.rs          # 读 CSV
│       ├── filter.rs        # 条件筛选
│       ├── dedup.rs         # 去重
│       ├── sort.rs          # 排序
│       ├── sample.rs        # 🆕 随机取样
│       ├── group_by.rs      # 分组聚合
│       ├── join.rs          # 表连接
│       ├── union.rs         # 纵向合并
│       ├── cast.rs          # 类型转换
│       ├── transform.rs     # 列变换（13 种动作）
│       ├── with_columns.rs  # 计算列
│       └── write.rs         # 输出（CSV / bash）
├── tests/
│   ├── integration.rs       # 14 个集成测试
│   └── fixtures/            # 测试用 CSV
└── output/                  # 默认输出目录
```

---

## 2. 已实现的 12 种操作

| # | 操作名 | 功能 | 关键字段 |
|---|--------|------|----------|
| 1 | `read` | 从 CSV 读取数据 | `source`, `alias`, `schema` |
| 2 | `filter` | 条件筛选（12 种操作符） | `conditions`, `logic` |
| 3 | `dedup` | 按列去重 | `subset`, `keep` |
| 4 | **`sample`** 🆕 | **随机取样（按行数/比例）** | **`n` / `fraction`, `seed`** |
| 5 | `sort` | 多列排序 | `by`, `limit`, `order` |
| 6 | `group_by` | 分组聚合（11 种函数） | `group_columns`, `aggregations` |
| 7 | `join` | 表连接（left/inner/outer/cross） | `left`, `right`, `how`, `on` |
| 8 | `union` | 纵向合并多数据集 | `inputs`, `with` |
| 9 | `cast` | 类型转换 | `columns`, `strict` |
| 10 | `with_columns` | 计算列（算术表达式） | `expressions` |
| 11 | `transform` | 列变换（13 种动作） | `transforms` |
| 12 | `write` | 输出到 CSV 或 bash | `target`, `select_columns` |

---

## 3. 核心架构

```
YAML 文件
    │
    ▼
config.rs ─── serde_yaml 反序列化 → PipelineConfig
    │
    ▼
executor.rs ─── run_pipeline()
    │
    ├─ 单 pipeline 模式：run_single_pipeline()
    └─ 多任务模式：   run_multi_task()
          │
          ▼
    execute_steps()
          │
          ├─ for each step:
          │     operations::execute_step(step, ctx)
          │     ctx.dump_last_to_temp()    ← 🆕 仅 use_temp_files=true
          │
          ▼
    ctx.cleanup_temp_files()               ← 🆕 总是调用（成功/失败）
```

### 3.1 数据集存储模型

```
Context {
    datasets: HashMap<String, Dataset>     // 命名数据集
    last_output: Option<Dataset>           // 上一步输出（隐式链）
    last_alias: Option<String>             // 🆕 跟踪最近别名
    task_outputs: HashMap<...>             // 跨任务引用
    temp_files: Vec<PathBuf>               // 🆕 临时文件注册
    temp_workspace: Option<PathBuf>        // 🆕 临时目录
    step_counter: usize                    // 🆕 步骤序号
}
```

### 3.2 Dataset 枚举

```rust
pub enum Dataset {
    Eager(DataFrame),     // 内存中的 DataFrame
    Lazy(LazyFrame),      // 延迟查询计划（或指向临时 CSV 的 LazyFileReader）
}
```

### 3.3 三种执行模式

| 模式 | 行为 | 适用场景 |
|------|------|----------|
| `lazy` | 构建查询计划，write 时统一 collect | 默认，中小数据集 |
| `eager` | 每步立即 collect 到内存 | 调试、小数据集（< 1M 行） |
| `streaming` | 一等流式模式：write 默认 sink_csv，group_by 自动 with_streaming，内存恒定 | 超大数据集（10GB+），两个 20GB 文件合并 |

---

## 4. 🆕 新特性详解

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

- **Eager 模式**：直接调用 Polars `DataFrame::sample_n()` / `sample_frac()`，支持 `with_replacement`
- **Lazy 模式**：通过 `with_row_index` + `hash(seed)` 生成伪随机列 → 排序 → limit → drop 辅助列，保证可重现
- **Lazy 限制**：`with_replacement=true` 在 lazy/streaming 模式下暂不支持
- **seed 行为**：相同输入 + 相同 seed 保证可重现；但 eager/lazy 模式的种子空间不同，会产出不同结果集（均为有效随机样本）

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
  mode: "eager"
  use_temp_files: true       # 开启逐步物化到磁盘
  temp_dir: "/ssd/tmp"       # 可选：指定临时目录
```

**运行效果：**

```
管道: temp_files_test
执行模式: Eager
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

---

## 5. 优化建议与最佳实践

### 5.1 内存优化

| 策略 | 配置 | 效果 |
|------|------|------|
| 中间结果落盘 | `use_temp_files: true` | 每步释放内存，峰值内存 ≈ 单步最大值 |
| Polars spill-to-disk | `temp_dir: "/ssd/tmp"` | 排序/join 溢出到 SSD |
| 低内存模式 | `low_memory: true` | 分批读取 CSV，减少峰值 |
| 控制并行度 | `n_threads: 2` | 降低并发内存需求 |
| 流式处理 | `mode: "streaming"` | 50GB+ 文件逐块处理 |

**大文件推荐组合：**

```yaml
execution:
  mode: "streaming"
  use_temp_files: true
  temp_dir: "/ssd/tmp"
  low_memory: true
  n_threads: 4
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
| 选择合适的模式 | 小数据用 `eager`（无查询计划开销），大数据用 `streaming` |
| 提前过滤 | 将 `filter` 和 `sample` 放在管线前面，减少后续处理量 |
| 避免不必要的 collect | lazy 模式下只有最后的 `write` 触发计算 |

### 5.4 可重现性

| 场景 | 建议 |
|------|------|
| 取样需要可重现 | 给 `sample` 设置固定 `seed` |
| Eager vs Lazy 差异 | `seed: 42` 在两种模式下产出不同但各自可重现 |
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
| 输入格式 | 仅 CSV | 支持 Parquet、JSON、数据库 |
| sample 放回取样 | lazy 模式不支持 | 在 lazy 计划中实现 reservoir sampling |
| 临时文件 | 仅 CSV 物化 | 支持 Parquet（列存，读更快） |
| 类型推断 | 重读 CSV 时靠 Polars 推断 | 保持原始 schema 到临时文件 |
| 进度反馈 | 仅行数 | 增加内存使用量提示 |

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

| 示例文件 | 操作覆盖 | 模式 | 特点 |
|----------|----------|------|------|
| `demo_01_filter_sort.yaml` | read, filter, sort, write | lazy | 基础链路 |
| `demo_02_group_join.yaml` | read, group_by, join, write | lazy | 聚合+连接 |
| `demo_03_eager_cast.yaml` | read, cast, write | eager | 类型转换 |
| `demo_04_streaming_union.yaml` | read, union, write | streaming | 合并+流式 |
| `demo_05_multi_task.yaml` | 多任务编排 | lazy | 跨任务引用 |
| `demo_06_large_file.yaml` | read, filter, sort, sample, write | streaming | 大文件优化 |
| `demo_all_ops.yaml` | 全部操作 | lazy | 完整链路 |
| `demo_sample.yaml` | sample (按行) | lazy | 随机取样 |
| `demo_sample_frac.yaml` | sample (按比例) | eager | 比例取样 |
| `demo_temp_files.yaml` | 完整链路+临时文件 | eager | 内存优化 |
| `demo_no_temp.yaml` | 对照：无临时文件 | eager | 对照实验 |

---

> 生成日期：2026-05-21
> 项目版本：0.1.0
> Rust edition：2024
> Polars 依赖：0.46
