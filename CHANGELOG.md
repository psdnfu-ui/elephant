# Changelog

## Unreleased — SQL TUI + YAML run 恢复

### 新增

- `**elephant sql --tui**`：交互式 SQL（F5 执行、命令历史、输出滚动、元命令 `help` / `show tables` / `show function` / `drop table` / `clean cache`）
- `**elephant run <yaml>**`：YAML 流水线（preflight、checkpoint、16 种算子 + `operation: sql`）
- `**elephant-session/src/pipeline/**`：runner + preflight + checkpoint，与 `ElephantSession` 共用 workspace/catalog
- TUI 帮助：`help` 完整 SQL 语句参考、`show function` 函数参考
- 恢复 `examples/`、`tests/pipelines/`、`YAML_REFERENCE.md`

### 说明

- TUI 与 YAML `run` 在 v0.15 架构迭代中曾短暂移除，**当前版本已恢复**并与 `elephant sql` 共用同一运行时。

---

## Unreleased — 工作区 env 子命令

### 新增

- `**elephant env`**：`init` / `get` / `set` / `info` 管理工作区 `{workspace}/env.toml`
- 运行时配置（分片大小、读写/shuffle 线程、日志级别等）按工作区持久化，非全局 `~/.elephant`
- 启动 session 时自动 ensure env.toml；SQL `SET` 同步写回 env.toml

---

## 历史 — `elephant sql` CLI（2026-05 架构迭代，部分已 superseded）

> 下列「移除 TUI」描述**仅反映该迭代中间状态**；当前版本已通过 `--tui` 恢复交互界面。见上方 Unreleased。

### 架构（Breaking，当时）

- ~~移除 TUI~~（已恢复：见 `elephant sql --tui`）
- **新增 `elephant sql` 子命令**：位置参数 / `-f` 文件 / stdin 管道执行单条 SQL
- 无子命令时打印 help（exit 2）
- 保留 `elephant remote` 子命令

---

## 历史 — Spark-SQL 引擎 + YAML 移除（2026-05 架构迭代，部分已 superseded）

> 下列「移除 YAML 流水线」描述**仅反映该迭代中间状态**；当前版本已恢复 `elephant run`。见上方 Unreleased。

### 架构（Breaking，当时）

- ~~CLI 默认 TUI~~ → 改为 `elephant sql` CLI（后恢复 `--tui`）
- ~~移除 YAML 流水线~~（已恢复：`elephant run`、preflight、checkpoint、`tests/pipelines/`）
- 新增 `session.sql()` + `sql/engine`（sqlparser 解析 → LogicalPlan → physical ops）
- 保留 `elephant remote` 子命令

### 新增 API（仍有效）

- `ElephantSession::sql()` — SELECT / CREATE VIEW/TABLE / INSERT / SHOW / DESCRIBE / SET
- `SqlResult` — DataFrame / Tables / Schema / Ok / TableCreated / Exported

### 先前（ElephantSession 4-crate）

- 合并为 **4 workspace crate**：`elephant-cli`, `elephant-session`, `elephant-storage`, `elephant-common`
- 新建 `elephant-session`：`ElephantSession`, `DataFrame`, `LogicalPlan`, physical ops, runtime, logging
- 移除独立 crate：`elephant-executor`, `elephant-context`, `elephant-ops`, `elephant-logger`, `elephant-config`
- 删除 `parquet_store` 模块与 `PARQUET_STORE.md`
- `ElephantSession::builder()`, `session.read()`, `session.table()`, `session.catalog()`
- `DataFrame` Lazy 链：`filter`, `select`, `join`, `group_by().count()`, `union`, `order_by`, `distinct`, `write()`

## v0.15.0 (2026-05-28) — 流式完整性 + 列裁剪 + 配对 join

### 新增

- `input_columns` / `output_columns` 替代 `select_columns`，双向列裁剪下推
- join 配对优化：`FileSet.shard_key` 元数据 + Context 命名存储 + 逐对 join
- `with_columns` 表达式增强：一元负号 `-col`、字符串字面量 `"..."`、`col + "_suffix"`
- `transform_explode` 子模块（116 行提取）

### 修复 (P0)

- `rename` Lazy 路径：`limit(0).collect()` 替代全量 collect
- `fill_null` 全局模式：同上
- `sample` Lazy 路径：启用 `sample_lazyframe`，移除死代码标记
- `hash_shard` Phase2：始终 streaming sink_parquet，消除 CSV 直接 OOM

### 优化 (P1)

- `elephant-ops` 去重：240→10 行 re-export，删 16 重复文件
- `union` rechunk: `true` → `false`
- `collect` 流式化：eager `Vec<DataFrame>` → streaming `LazyFrame` concat
- `sort` 外排文档化（Polars 内部自动处理）

### 测试

- 根目录集成测试修复：移除 `ExecutionMode`，15/15 通过

## v0.13.1 (2026-05-28) — 清理 + 并行化

### 变更

- 删除 shard/merge/shuffle 模块（~1300 行旧代码）
- context.rs 清理 temp_files/temp_workspace/step_counter 等死代码
- FileSet 逐文件循环并行化（rayon par_iter + step.threads）
- collect 重新分片支持（shard_by 字段）
- 文档更新：README / help / CHANGELOG

---

## v0.13.0 (2026-05-28) — 流水线级分片

### 新增

- `file_set.rs` — 分片文件集合，算子间传递结构
- `hash_shard.rs` — 入口 hash/等宽分片，streaming 读入→分流写入
- 智能分片：文件大小驱动 ≤1024，<128MB 不分片
- YAML: `Step.threads`、`execution.shard_size_mb`、`--shard-concurrency`
- executor FileSet 路径：read→分片→逐文件执行→write 闭环
- stateless/sort/with_columns/sample 逐文件循环；union/collect 惰性标记
- 内存：所有分片之和 → 最大单分片

### 保留

- shard/merge/shuffle 引擎保留为 hash 算子 fallback

---

## v0.12.0 (2026-05-27) — 磁盘化分片合并

### 变更

- 分片-合并全链路磁盘化，不再在内存中累积所有分片结果
  - `streaming_sharder.rs`：Phase 2 per-shard sink_parquet，Phase 3 scan_parquet → concat → merge
  - `shard/mod.rs finalize_shards`：同样磁盘化改造
  - `merge/merger.rs`：新增 `merge_shards_from_parquet` 磁盘合并函数
- 峰值内存边界从「所有分片之和」降为「最大单个分片」
- 分片临时 Parquet 文件执行后自动清理

---

## v0.11.3 (2026-05-27) — Parquet 中间格式

### 变更

- temp 和 shard 中间格式从 CSV 切换为 Parquet
  - `streaming_sharder.rs`：sink_csv → sink_parquet，LazyCsvReader → LazyFrame::scan_parquet
  - `context.rs dump_last_to_temp`：CsvWriter/sink_csv → ParquetWriter/sink_parquet
  - `memory_tests.rs`：4 个测试全部切换为 Parquet 路径
- Parquet 作为中间格式保留列类型、更好压缩、避免 String 编码往返开销

### 修复

- 集成测试编译错误（预存）

---

## v0.11.0 (2026-05-27) — 工业级正式版

### 新增

- `StoragePlugin` trait：插件名称/版本/能力自描述
- `low_memory_mode`：strict 模式 YAML 配置
- checkpoint `schema_version`：向前兼容
- `max_retries`：算子重试配置
- JSON 日志格式：`ELEPHANT_LOG_FORMAT=json`
- 结构化步骤追踪：step_id/op/duration/rows/rss
- 管线汇总报告：步骤数/总耗时自动输出
- Docker 支持：`docker build -t elephant .`

### 修复

- 清理 4 个编译 warning（csv_io.rs）

### 变更

- 版本升级：v0.10.1 → v0.11.0

---

## v0.10.1 (2026-05-27) — 存储插件架构

### 新增

- `DataReader`/`DataWriter` trait + `IoRegistry` 插件式存储架构
- `CsvReader`/`CsvWriter` 真实实现
- 自动版本管理：`version.yaml` + `bump-version.sh` + `commit-release.sh`

### 移除

- MySQL 全部代码（67 处）+ mysql crate 依赖

---

## v0.10.0 (2026-05-27) — Streaming 统一

### 新增

- Streaming-only 执行引擎
- 两阶段分片引擎 `streaming_sharder.rs`
- Hash Shuffle 优化（AnyValue::hash + index-based take）
- Merge 正确性修复（weighted mean + std/var/median/quantile）
- sorted_merge 去重排序优化
- Arc 共享状态 fork 零拷贝

### 移除

- ExecutionMode 枚举（Eager/Lazy 模式）

---

## v0.9.0 (2026-05-21) — Workspace 重构

### 新增

- 多 crate workspace：interface/storage/context/ops/core/cli
- 16 种操作算子
- 示例 YAML 16 个
- 集成测试 18 个