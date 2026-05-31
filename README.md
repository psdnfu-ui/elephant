# elephant

Spark-SQL CLI + CSV/Parquet 数据处理，基于 Rust + Arrow 54 + Parquet 54（v0.15.0）。

**workspace**: `elephant-common` + `elephant-storage` + `elephant-session` + `elephant` CLI binary

## 快速开始

```sh
# 编译
cargo build --release

# 执行 SQL（位置参数）
cargo run -- sql "SHOW TABLES"

# 从文件执行
cargo run -- sql -f query.sql

# 管道/stdin
echo "SHOW TABLES" | cargo run -- sql

# 安装后
cargo install --path . --locked
elephant sql "CREATE TABLE log OPTIONS(path='input/data.csv')"
elephant sql "SELECT * FROM log LIMIT 10"
```

无子命令时打印 help 并退出（exit 2）。

## 支持的 SQL（v1）


| 语句           | 示例                                                                    |
| ------------ | --------------------------------------------------------------------- |
| SELECT       | `elephant sql "SELECT * FROM log LIMIT 10"`（须先注册表） |
| CREATE VIEW  | `elephant sql "CREATE TEMP VIEW v AS SELECT * FROM log"`（基于已有 table/view） |
| CREATE TABLE | `elephant sql "CREATE TABLE t OPTIONS(path='/path/data.csv')"` — 文件导入入口，持久化至 workspace |
| INSERT       | `elephant sql "INSERT OVERWRITE TABLE out SELECT * FROM t"`           |
| SHOW TABLES  | `elephant sql "SHOW TABLES"`                                          |
| DESCRIBE     | `elephant sql "DESCRIBE TABLE t"`                                     |
| SET          | `elephant sql "SET elephant.shuffle.partitions = 8"`                  |


**SELECT 不支持** `FROM '文件路径'`。须先用 `CREATE TABLE OPTIONS(path=...)`（或 `CREATE TEMP TABLE`）导入，再 `SELECT FROM 表名`。`CREATE TEMP VIEW` 只能基于已注册的 table/view 定义，不能从文件路径创建。

`CREATE TABLE` 分三阶段执行，日志可见各步骤：

1. **read**：CSV/Parquet 读入 `{workspace}/read/{uuid}/` 并按 `shard_size_mb` 分片
2. **shard 入库**：分片 rename 至 `{workspace}/tables/{name}/`，写入 `catalog.toml`
3. **cleanup**：删除已搬空的 `read/{uuid}/`

CLI 输出 **行数** 与 **列类型**；详细阶段日志（read 开始/完成、shard 入库、清理 staging）走 Logger。后续查询需使用相同 `--workspace`：

```sh
elephant sql "CREATE TABLE log OPTIONS(path='input/data.csv')"
# Table 'log' created from input/data.csv (1234 rows)
#   col1: Utf8
#   ...

elephant sql "SELECT * FROM log LIMIT 10"
elephant sql "SHOW TABLES"
```

`CREATE TEMP VIEW` 仅当前 session 有效，不写入 catalog，且只能引用已有 table/view。

### sql 子命令选项


| 选项                 | 说明                        |
| ------------------ | ------------------------- |
| `SQL`（位置参数）        | 单条 SQL 语句                 |
| `-f, --file FILE`  | 从文件读取 SQL                 |
| （stdin 管道）         | 无参数且 stdin 非 TTY 时读 stdin |
| `--workspace PATH` | 工作区目录（默认 `./.workspace`）  |


## 工作区配置（env.toml）

运行时参数（分片大小、读写线程等）按工作区持久化至 `{workspace}/env.toml`，启动 session 时自动初始化。

```sh
# 显式初始化（已存在时跳过，--force 覆盖）
elephant env init
elephant env init --workspace ./my_ws --force

# 读取 / 设置
elephant env get read.threads
elephant env set shard.size.mb 32

# 查看全部项、默认值与说明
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
use elephant_session::{ElephantSession, SqlResult};

let session = ElephantSession::builder()
    .workspace("./.workspace")
    .build()?;

session.sql("CREATE TABLE orders OPTIONS(path='data/orders.csv')")?;
match session.sql("SELECT * FROM orders LIMIT 5")? {
    SqlResult::DataFrame(df) => { /* df.collect_file_set() */ }
    _ => {}
}
```

详见 [elephant-session/ELEPHANT_SESSION.md](elephant-session/ELEPHANT_SESSION.md) 与 [ARCHITECTURE.md](ARCHITECTURE.md)。

## 测试

```sh
cargo test --workspace
```

33 条 SQL 集成测试 + CLI smoke tests 覆盖 read/filter/join/group_by/sort/insert 等主要路径。