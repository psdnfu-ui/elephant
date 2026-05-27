# Changelog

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
