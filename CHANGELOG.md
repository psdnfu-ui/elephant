# Changelog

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
