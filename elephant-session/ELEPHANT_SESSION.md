# ElephantSession

Spark 风格运行时入口（`elephant-session` crate）。

## CLI 入口

| 命令 | 说明 |
| ---- | ---- |
| `elephant sql "..."` | 单条 SQL |
| `elephant sql --tui` | 交互式 TUI（元命令 `help` / `show tables` / `show function` 等） |
| `elephant run pipeline.yaml` | YAML 流水线（legacy 算子 + `operation: sql`） |

## 快速开始

```rust
use elephant_session::{ElephantSession, SaveMode, SqlResult};

let session = ElephantSession::builder()
    .app_name("pipeline")
    .warehouse("/data/warehouse")
    .workspace("/tmp/elephant")
    .config("elephant.shuffle.partitions", "8")
    .build()?;

match session.sql("SHOW TABLES")? {
    SqlResult::Tables(names) => { /* ... */ }
    _ => {}
}

session.sql("CREATE TABLE orders OPTIONS(path='data/orders.csv')")?;
session.sql("CREATE TEMP VIEW active AS SELECT * FROM orders WHERE status = 'ok'")?;
session.sql("INSERT OVERWRITE TABLE result SELECT * FROM active")?;

// DataFrame API
let df = session.read().parquet("/data/in/*.parquet")?;
let users = session.table("users")?;

let out = df
    .filter(elephant_session::Expr::col("status"))?
    .join(&users, &["user_id"], elephant_session::JoinType::Inner)?
    .group_by(&["region"])
    .count()?;

out.write().mode(SaveMode::Overwrite).parquet("/data/out")?;
```

## YAML 流水线 API

```rust
use elephant_session::{CliRunArgs, run_pipeline, run_pipeline_from_str};
use std::path::Path;

run_pipeline(Path::new("pipeline.yaml"), &CliRunArgs {
    assume_yes: true,
    workspace: Some("./.workspace".into()),
    ..Default::default()
})?;

run_pipeline_from_str(yaml_str, &CliRunArgs::default())?;
```

YAML 中 `operation: sql` 调用 `session.sql()`；SELECT 结果可通过 `alias` 物化为 pipeline FileSet，供后续 `write` / `join` 等步骤引用。可选 `input` 将 legacy 别名注册为 TEMP TABLE `_pipe_{input}`。

## Spark ↔ Elephant 对照

| Spark | Elephant |
| ----- | -------- |
| `SparkSession` | `ElephantSession` |
| `spark.conf` | `session.conf()` / `RuntimeConfig` / `env.toml` |
| `spark.read.parquet` | `session.read().parquet()` |
| `spark.table` | `session.table()` / `session.catalog()` |
| `DataFrame` | `DataFrame`（Lazy `LogicalPlan`） |
| `df.write.mode().parquet()` | `df.write().mode(SaveMode).parquet()` |
| `spark.sql` | `session.sql()` |
| Catalyst 逻辑计划 | `sql/plan.rs` LogicalPlan |
| 物理算子 | `physical/`（16 ops + YAML `sql` 步骤） |
| FileSource/Sink | `elephant-storage` |
| BlockManager 分片 | `elephant-common` `FileSet` |

## v1 SQL 支持

完整语法、子句、函数与示例见 [SQL_REFERENCE.md](../SQL_REFERENCE.md)。摘要如下：

### 语句

| 语句 | 说明 |
| ---- | ---- |
| `SELECT ... FROM table` | WHERE / JOIN / GROUP BY / HAVING / ORDER BY / LIMIT / DISTINCT |
| `CREATE [TEMP] VIEW name AS SELECT ...` | 基于已注册 table/view |
| `CREATE [TEMP] TABLE name OPTIONS(path=...)` | 从 CSV/Parquet 导入 |
| `CREATE TABLE name AS SELECT ...` | 查询结果注册或导出 |
| `INSERT [OVERWRITE\|INTO] TABLE name SELECT ...` | 写入表 |
| `DROP TABLE [IF EXISTS] name` | 删除表或视图（catalog + 分片） |
| `SHOW TABLES` | 列出已注册表 |
| `DESCRIBE [TABLE] name` | 已注册表 schema |
| `SET key = value` | 运行时配置（写回 env.toml） |

### SELECT 扩展

| 能力 | 说明 |
| ---- | ---- |
| JOIN | INNER / LEFT OUTER / RIGHT OUTER；`ON col = col` 或 `USING (col)` |
| UNION / UNION ALL | 两路结果合并 |
| TABLESAMPLE | `(N ROWS \| P PERCENT)` 全局随机抽样 |
| 标量函数 | `upper` / `lower` / `trim` / `substring` / `regexp_*` / `json_*` / `xml_*` / `explode` 等 |
| 聚合 | `count` / `sum` / `avg` / `min` / `max` |
| 四则运算 | `col + col` 等，须 `AS` 别名 |

### 限制

- SELECT **不支持** `FROM '文件路径'`；须先 `CREATE TABLE OPTIONS(path=...)`
- 同一 SELECT 不可混用聚合与标量函数/算术表达式
- 同一 SELECT 仅允许一个行展开函数（explode/json_explode/xml_explode）
- `md5` / `sha256` 等仅 YAML `transform` 动作，非 SQL 函数

### SET 键（示例）

`elephant.shard.size.mb`、`elephant.read.threads`、`elephant.write.threads`、`elephant.shuffle.partitions`（别名 `spark.sql.shuffle.partitions`）、`elephant.log.level`、`elephant.read.chunk.size`、`elephant.window.coefficient`、`elephant.cache.enabled`

## 4-crate 架构

```
elephant-cli → elephant-session → elephant-storage → elephant-common
                              ↘ elephant-common
```

- **用户 / CLI** 只依赖 `elephant-session`
- **SQL** 经 `sql/engine` 解析 → LogicalPlan → physical ops 物化为 `FileSet`
- **YAML run** 经 `pipeline/runner` → `execute_step` + `session.sql()`

## 模块树

```
elephant-session/src/
  session/     — ElephantSession builder, sql() 入口
  sql/         — DataFrame, LogicalPlan, Catalog, engine/
  pipeline/    — runner, preflight, checkpoint
  physical/    — 16 算子 + sql（YAML）
  runtime/     — Context, RuntimeConfig
  logging/     — PipelineLogger, LogSink（TUI 用）

elephant-cli/src/tui/   — sql --tui 交互界面
```

physical IR 类型（`Step`, `PipelineConfig`, `SourceDef` 等）位于 `elephant-common::config`。
