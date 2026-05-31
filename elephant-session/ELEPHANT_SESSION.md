# ElephantSession

Spark 风格运行时入口（`elephant-session` crate）。

## 快速开始

```rust
use elephant_session::{ElephantSession, SaveMode, SqlResult};

let session = ElephantSession::builder()
    .app_name("pipeline")
    .warehouse("/data/warehouse")
    .workspace("/tmp/elephant")
    .config("elephant.shuffle.partitions", "8")
    .build()?;

// Spark-SQL
match session.sql("SHOW TABLES")? {
    SqlResult::Tables(names) => { /* ... */ }
    _ => {}
}

session.sql("CREATE TEMP VIEW orders AS SELECT * FROM '/data/orders.csv'")?;
session.sql("INSERT OVERWRITE TABLE result SELECT * FROM orders WHERE status = 'ok'")?;

// DataFrame API
let df = session.read().parquet("/data/in/*.parquet")?;
let users = session.table("db.users")?;

let out = df
    .filter(elephant_session::Expr::col("status"))?
    .join(&users, &["user_id"], elephant_session::JoinType::Inner)?
    .group_by(&["region"])
    .count()?;

out.write().mode(SaveMode::Overwrite).parquet("/data/out")?;
```

CLI 命令行执行 SQL：`elephant sql "SHOW TABLES"`。

## Spark ↔ Elephant 对照

| Spark | Elephant |
|-------|----------|
| `SparkSession` | `ElephantSession` |
| `spark.conf` | `session.conf()` / `RuntimeConfig` |
| `spark.read.parquet` | `session.read().parquet()` |
| `spark.table` | `session.table()` / `session.catalog()` |
| `DataFrame` | `DataFrame`（Lazy `LogicalPlan`） |
| `df.write.mode().parquet()` | `df.write().mode(SaveMode).parquet()` |
| `spark.sql` | `session.sql()` |
| Catalyst 逻辑计划 | `sql/plan.rs` LogicalPlan |
| 物理算子 | `session/physical`（16 ops） |
| FileSource/Sink | `elephant-storage` |
| BlockManager 分片 | `elephant-common` `FileSet` |

## v1 SQL 支持

| 语句 | 说明 |
|------|------|
| `SELECT ... FROM path/table` | WHERE / JOIN / GROUP BY / ORDER BY / LIMIT / DISTINCT |
| `CREATE [TEMP] VIEW name AS SELECT ...` | 注册临时/持久视图 |
| `CREATE TABLE name ...` | AS SELECT 或 OPTIONS(path=...) |
| `INSERT [OVERWRITE\|INTO] TABLE name SELECT ...` | 写入表 |
| `SHOW TABLES` | 列出已注册表 |
| `DESCRIBE [TABLE] name` | 已注册表 schema |
| `SET key = value` | 运行时配置（如 `elephant.shuffle.partitions`） |

## 4-crate 架构

```
elephant-cli → elephant-session → elephant-storage → elephant-common
                              ↘ elephant-common
```

- **用户 / CLI** 只依赖 `elephant-session`
- **SQL 语句** 经 `sql/engine` 解析 → LogicalPlan → physical ops 物化为 `FileSet`

## 模块树

```
elephant-session/src/
  session/     — ElephantSession builder, sql() 入口
  sql/         — DataFrame, LogicalPlan, Catalog, engine/
  physical/    — 16 算子（原 elephant-ops）
  runtime/     — TableRegistry, Context（原 elephant-context）
  logging/     — PipelineLogger（原 elephant-logger）
```

physical IR 类型（`Step`, `SourceDef` 等）位于 `elephant-common::config`。
