# Elephant 项目开发指令

> 4-crate Spark 模型 + Spark-SQL CLI

## 项目概述

elephant 是 Spark-SQL CLI + CSV/Parquet 数据处理，Rust + Arrow 54 + Parquet 54 + Rayon。

## 4 子项目架构

```
elephant-cli     → elephant sql + elephant remote
elephant-session → ElephantSession, session.sql(), DataFrame, sql/engine, physical, runtime
elephant-storage → DataReader/DataWriter, CSV/Parquet, 远程, 解压
elephant-common  → error, FileSet, encoding, physical IR (config/)
```

### 已移除

| 旧组件 | 说明 |
|--------|------|
| YAML pipeline CLI | `run` / `create` / `help` 已删除 |
| scheduler/ | 已删除；SQL 经 sql/engine 直接物化 |
| tests/pipelines/ | 已由 SQL 集成测试替代 |

## 开发规范

```sh
cargo check
cargo clippy
cargo test -p elephant-session
cargo test --workspace
```

### 添加新 SQL 语句支持

1. `elephant-session/src/sql/engine/parser.rs` — 必要时语法归一化
2. `sql/engine/planner.rs` — AST → LogicalPlan / 副作用
3. SQL 集成测试 `tests/integration.rs`

### 添加新 physical 算子

1. `elephant-session/src/physical/operations/` 新建文件
2. 实现 `Operation` trait
3. `define_op!` 注册
4. `execute_plan` 或 planner 桥接 + `cargo test`

### 添加 DataFrame 算子

1. 扩展 `sql/plan.rs` LogicalPlan 节点
2. `session/elephant_session.rs` `execute_plan` 桥接 physical op
3. `sql/dataframe.rs` 链式 API

详见 [elephant-session/ELEPHANT_SESSION.md](../elephant-session/ELEPHANT_SESSION.md)
