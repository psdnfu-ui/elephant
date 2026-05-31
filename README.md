# elephant

Spark-SQL CLI + CSV/Parquet 数据处理，基于 Rust + Arrow 54 + Parquet 54（v0.16.2）。

**workspace**: `elephant-common` + `elephant-storage` + `elephant-session` + `elephant` CLI binary

## CLI 子命令


| 子命令      | 说明                                                 |
| -------- | -------------------------------------------------- |
| `run`    | 执行 YAML 流水线（16 种算子 + `operation: sql`）             |
| `sql`    | 执行单条 Spark-SQL（位置参数 / `-f` / stdin）；`--tui` 启动交互界面 |
| `env`    | 管理工作区 `env.toml`（`init` / `get` / `set` / `info`）  |
| `remote` | 管理 SFTP/FTP 远程连接                                   |


无子命令时打印 help 并退出（exit 2）。

## 快速开始

```sh
# 编译
cargo build --release

# 执行 SQL（位置参数）
cargo run -- sql "SHOW TABLES"

# 从文件执行
cargo run -- sql -f query.sql

# 交互式 TUI
cargo run -- sql --tui

# YAML 流水线
cargo run -- run examples/demo_01_filter_sort.yaml -y

# 安装后
cargo install --path . --locked
elephant sql "CREATE TABLE log OPTIONS(path='input/data.csv')"
elephant sql "SELECT * FROM log LIMIT 10"
```

## 支持的 SQL（v1）


| 语句           | 示例                                                                                   |
| ------------ | ------------------------------------------------------------------------------------ |
| SELECT       | `elephant sql "SELECT * FROM log LIMIT 10"`（须先注册表）                                   |
| CREATE VIEW  | `elephant sql "CREATE TEMP VIEW v AS SELECT * FROM log"`（基于已有 table/view）            |
| CREATE TABLE | `elephant sql "CREATE TABLE t OPTIONS(path='/path/data.csv')"` — 文件导入，持久化至 workspace |
| INSERT       | `elephant sql "INSERT OVERWRITE TABLE out SELECT * FROM t"`                          |
| SHOW TABLES  | `elephant sql "SHOW TABLES"`                                                         |
| DROP TABLE   | `elephant sql "DROP TABLE t"` / `DROP TABLE IF EXISTS t`                             |
| DESCRIBE     | `elephant sql "DESCRIBE TABLE t"`                                                    |
| SET          | `elephant sql "SET elephant.shuffle.partitions = 8"`                                 |


**SELECT 不支持** `FROM '文件路径'`。须先用 `CREATE TABLE OPTIONS(path=...)`（或 `CREATE TEMP TABLE`）导入，再 `SELECT FROM 表名`。

SELECT 另支持 **DISTINCT**、**UNION / UNION ALL**、**TABLESAMPLE (N ROWS  P PERCENT)**、INNER/LEFT/RIGHT JOIN 等；完整说明见 [SQL_REFERENCE.md](SQL_REFERENCE.md) 或 TUI 内 `help` / `show function`。

`CREATE TABLE` 分三阶段执行，日志可见各步骤：

1. **read**：CSV/Parquet 读入 `{workspace}/read/{uuid}/` 并按 `shard_size_mb` 分片
2. **shard 入库**：分片 rename 至 `{workspace}/tables/{name}/`，写入 `catalog.toml`
3. **cleanup**：删除已搬空的 `read/{uuid}/`

CLI 输出 **行数** 与 **列类型**；后续查询需使用相同 `--workspace`：

```sh
elephant sql "CREATE TABLE log OPTIONS(path='input/data.csv')"
elephant sql "SELECT * FROM log LIMIT 10"
```

### sql 子命令选项


| 选项                 | 说明                                 |
| ------------------ | ---------------------------------- |
| `SQL`（位置参数）        | 单条 SQL 语句                          |
| `-f, --file FILE`  | 从文件读取 SQL                          |
| （stdin 管道）         | 无参数且 stdin 非 TTY 时读 stdin          |
| `--workspace PATH` | 工作区目录（默认 `./.workspace`）           |
| `--tui`            | 启动交互式 SQL TUI（不可与 SQL 参数或 `-f` 同用） |


## 交互式 TUI（`elephant sql --tui`）

```sh
elephant sql --tui
elephant sql --tui --workspace ./my_ws
```


| 操作          | 说明            |
| ----------- | ------------- |
| F5 / Ctrl+G | 执行输入          |
| Enter       | 换行            |
| ↑ / ↓       | 命令历史（光标在首/末行） |
| Alt+↑/↓     | 滚动输出          |
| Ctrl+L      | 清空输出          |
| q / Ctrl+C  | 退出            |


内置元命令（F5 执行，非 SQL 引擎语法）：


| 命令                  | 说明          |
| ------------------- | ----------- |
| `help`              | SQL 语句与子句参考 |
| `show tables`       | 列出工作区已注册表   |
| `show function`     | 转换函数与聚合函数参考 |
| `drop table <name>` | 删除指定表       |
| `clean cache`       | 清空 SQL 阶段缓存 |


## YAML 流水线（`elephant run`）

```sh
elephant run pipeline.yaml -y
elephant run pipeline.yaml --dry-run   # 仅预校验
elephant run pipeline.yaml --resume    # 断点续跑
```

支持 **16 种 YAML 算子**（read/filter/join/write/collect 等）及 `**operation: sql`**（共 17 种），与 `elephant sql` 共用 workspace 与 catalog。详见 [YAML_REFERENCE.md](YAML_REFERENCE.md)。


| 选项                                       | 说明                                 |
| ---------------------------------------- | ---------------------------------- |
| `-y, --yes`                              | 跳过 WARNING 交互确认                    |
| `--dry-run`                              | 仅预执行校验，不跑步骤                        |
| `--resume`                               | 跳过 checkpoint 中已完成步骤               |
| `--workspace PATH`                       | 工作区（覆盖 YAML `execution.workspace`） |
| `--log-level LEVEL`                      | 覆盖 YAML `execution.log_level`      |
| `--read-threads N` / `--write-threads N` | 覆盖 IO 线程数                          |


## 工作区配置（env.toml）

运行时参数（分片大小、读写线程等）按工作区持久化至 `{workspace}/env.toml`，启动 session 时自动初始化。

```sh
elephant env init
elephant env get read.threads
elephant env set shard.size.mb 32
elephant env info
```

SQL `SET` 同样写回 env.toml，例如：

```sh
elephant sql "SET elephant.read.threads = 2"
```


| 命令                  | 说明            |
| ------------------- | ------------- |
| `env init`          | 写入默认 env.toml |
| `env get [KEY]`     | 读取单项或列出全部     |
| `env set KEY VALUE` | 设置并持久化        |
| `env info`          | 表格展示当前值与默认值   |


## 远程连接

```sh
elephant remote add myserver \
  --type sftp --host 192.168.1.100 --port 22 \
  --user admin --password secret --path /data

elephant remote list
elephant remote ping myserver
```

## 编程 API

```rust
use elephant_session::{ElephantSession, CliRunArgs, SqlResult, run_pipeline};
use std::path::Path;

let session = ElephantSession::builder()
    .workspace("./.workspace")
    .build()?;

session.sql("CREATE TABLE orders OPTIONS(path='data/orders.csv')")?;
match session.sql("SELECT * FROM orders LIMIT 5")? {
    SqlResult::DataFrame(df) => { /* df.collect_preview() */ }
    _ => {}
}

run_pipeline(Path::new("pipeline.yaml"), &CliRunArgs { assume_yes: true, ..Default::default() })?;
```

详见 [elephant-session/ELEPHANT_SESSION.md](elephant-session/ELEPHANT_SESSION.md) 与 [ARCHITECTURE.md](ARCHITECTURE.md)。

## 测试

```sh
cargo test --workspace
cargo test -p elephant --test run_cmd    # YAML run CLI
cargo test -p elephant tui               # TUI 单元测试
```

SQL 集成测试、`tests/pipelines/` YAML 用例及 CLI smoke tests 覆盖 read/filter/join/group_by/sql 步骤等主要路径。