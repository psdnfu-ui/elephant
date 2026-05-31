# Elephant (v0.15.0)

Spark-SQL CLI + CSV/Parquet 数据处理，Rust + Arrow 54 + Parquet 54 + Rayon。

## 4 子项目（Spark 模型）


| Crate                | 职责                                                                           |
| -------------------- | ---------------------------------------------------------------------------- |
| **elephant-cli**     | CLI 入口：`run` + `sql`（含 `--tui`）+ `env` + `remote`                            |
| **elephant-session** | `ElephantSession`、`session.sql()`、`pipeline/`、DataFrame、physical ops、runtime |
| **elephant-storage** | Parquet/CSV/remote/decompress；纯 I/O 插件（`DataReader`/`DataWriter`）            |
| **elephant-common**  | `PipelineError`、`FileSet` 分片、encoding、physical IR（`Step`、`PipelineConfig` 等） |


已合并进 `elephant-session`（不再独立 crate）：executor、context、ops、logger；config IR 在 `elephant-common::config`。

## 分层规则

1. **CLI → Session 唯一链** — 外部只依赖 `elephant-session`
2. **Session ↔ Storage** — 通过 `DataReader`/`DataWriter` trait（I/O 插件边界）
3. **SQL → LogicalPlan → physical** — `session.sql()` 解析为计划，物化经 physical ops
4. **YAML run → pipeline runner** — `elephant run` 逐步 `execute_step`；`operation: sql` 调用 `session.sql()`，与 CLI sql 共用 workspace/catalog
5. **collect 前置** — dedup/sort/join/group_by 须先 collect + shard_by
6. **远程 IO 仅 read/write** — SFTP/FTP 下载仅在 read、上传仅在 write

## 开发流程

需求 → DM 拆分 → 开发 → 测试 → 代码审核 → DM 验收 → `./bump-version.sh` + `./commit-release.sh`

提交前：

```sh
cargo check && cargo clippy
cargo test -p elephant-session
cargo test -p elephant --test run_cmd
cargo test -p elephant tui
cargo test --workspace
```

## 详细文档

- [elephant-session/ELEPHANT_SESSION.md](elephant-session/ELEPHANT_SESSION.md) — Spark ↔ Elephant API 对照
- [ARCHITECTURE.md](ARCHITECTURE.md) — 算子与分片模型
- [YAML_REFERENCE.md](YAML_REFERENCE.md) — YAML 流水线配置
- [SQL_REFERENCE.md](SQL_REFERENCE.md) — Spark-SQL 语法、子句与函数
- [README.md](README.md) — 快速开始与 CLI 子命令

