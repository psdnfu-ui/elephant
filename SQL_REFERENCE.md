# SQL 参考

Elephant v1 Spark-SQL 语法、子句与函数说明。CLI `elephant sql`、TUI（`elephant sql --tui`）与 YAML `operation: sql` 共用同一引擎与 workspace/catalog。

## CLI 命令


| 命令                              | 说明                                                                       |
| ------------------------------- | ------------------------------------------------------------------------ |
| `elephant sql "..."`            | 执行单条 SQL                                                                 |
| `elephant sql -f query.sql`     | 从文件执行                                                                    |
| `elephant sql --tui`            | 交互式 TUI                                                                  |
| `elephant sql --workspace PATH` | 指定工作区（catalog、分片、env.toml）                                               |
| `elephant run pipeline.yaml`    | YAML 流水线中的 `operation: sql` 步骤（见 [YAML_REFERENCE.md](YAML_REFERENCE.md)） |


> **workspace**：CLI `--workspace` > 默认 `./.workspace`。`CREATE TABLE` 持久化至 workspace；后续查询须使用相同 workspace。

### TUI 元命令（非 SQL 引擎语法）


| 命令                  | 说明                              |
| ------------------- | ------------------------------- |
| `help`              | SQL 语句与子句参考（不含函数详情）             |
| `show tables`       | 列出工作区已注册表                       |
| `show function`     | 转换函数与聚合函数参考                     |
| `drop table <name>` | 等价于 `DROP TABLE <name>`（推荐直接使用 SQL 语法） |
| `clean cache`       | 清空 SQL 阶段缓存（`workspace/cache/`） |


TUI 快捷键：F5 / Ctrl+G 执行；Enter 换行；↑/↓ 历史；Alt+↑/↓ 滚动输出；Ctrl+L 清空；q / Ctrl+C 退出。

---

## DDL / DML 语句


| 语句                                                 | 说明                                      |
| -------------------------------------------------- | --------------------------------------- |
| `CREATE TABLE [TEMP] name OPTIONS(...)`            | 从 CSV/Parquet 导入并注册表；`TEMP` 仅当前 session |
| `CREATE TABLE name AS SELECT ...`                  | 查询结果注册为表                                |
| `CREATE TABLE name OPTIONS(path='...') SELECT ...` | 查询结果导出（csv/json/parquet 由路径推断）          |
| `CREATE [TEMP] VIEW name AS SELECT ...`            | 基于已注册 table/view 定义视图                   |
| `INSERT OVERWRITE TABLE t SELECT ...`              | 覆盖写入                                    |
| `INSERT INTO TABLE t SELECT ...`                   | 追加写入                                    |
| `SHOW TABLES`                                      | 列出 catalog 中已注册表                        |
| `DROP TABLE [IF EXISTS] name`                      | 删除表（catalog + 分片目录）；支持 `DROP VIEW`      |
| `DESCRIBE TABLE t` / `DESC t`                      | 显示已注册表的列名与类型                            |
| `SET key = value`                                  | 运行时配置，写回 `workspace/env.toml`           |


### CREATE TABLE OPTIONS

```sql
CREATE TABLE [TEMP] name OPTIONS(
  path='...',
  has_header=true,              -- 默认 true
  column_names='a,b,c',         -- has_header=false 时必填
  separator=','                 -- CSV 分隔符
)
```

`CREATE TABLE` 执行三阶段：read 分片 → 入库 `tables/{name}/` + `catalog.toml` → cleanup 临时 read 目录。

---

## SET 支持的键


| 键                             | 说明                                             |
| ----------------------------- | ---------------------------------------------- |
| `elephant.shard.size.mb`      | 分片大小（MB）                                       |
| `elephant.read.threads`       | 读取线程数                                          |
| `elephant.write.threads`      | 写入线程数                                          |
| `elephant.shuffle.partitions` | Shuffle 分区数（别名 `spark.sql.shuffle.partitions`） |
| `elephant.log.level`          | 日志级别                                           |
| `elephant.read.chunk.size`    | 读取块大小                                          |
| `elephant.window.coefficient` | 窗口系数                                           |
| `elephant.cache.enabled`      | SQL 阶段缓存开关                                     |


完整默认值：`elephant env info`。

---

## SELECT 子句


| 子句                                 | 说明                                                                    |
| ---------------------------------- | --------------------------------------------------------------------- |
| `FROM table`                       | 须先 `CREATE TABLE` 注册；**不支持** `FROM '文件路径'`                            |
| `FROM (subquery)`                  | 派生表                                                                   |
| `TABLESAMPLE (N ROWS | P PERCENT)` | 全局随机抽样                                                                |
| `JOIN`                             | `INNER` / `LEFT OUTER` / `RIGHT OUTER`；`ON col = col` 或 `USING (col)` |
| `WHERE`                            | `AND` 组合；`=`, `!=`, `>`, `>=`, `<`, `<=`                              |
| `GROUP BY` / `HAVING`              | HAVING 中的聚合须与 SELECT 列表一致                                             |
| `ORDER BY`                         | 按列名排序                                                                 |
| `LIMIT n`                          | 整数行数限制                                                                |
| `DISTINCT`                         | 去重                                                                    |
| `UNION` / `UNION ALL`              | 两路结果合并                                                                |
| 四则运算                               | `col + col` 等，须 `AS` 别名                                               |


---

## 限制与注意事项

- SELECT **不支持** `FROM '文件路径'`，须先 `CREATE TABLE OPTIONS(path=...)`
- 同一 SELECT **不可混用**聚合函数与标量函数/算术表达式
- 同一 SELECT **仅允许一个**行展开函数（`explode` / `json_explode` / `xml_explode` / `regex_explode`）
- `GROUP BY` 查询中，SELECT 非聚合列须出现在 `GROUP BY`
- 不支持 `FULL` / `CROSS JOIN`、非等值 `JOIN ON`
- `md5` / `sha256` 等仅 YAML pipeline `transform` 动作，**非 SQL 函数**

TUI 内 `help` 显示语句与子句；函数列表见 `show function` 或下文 [函数参考](#函数参考)。

---

## 函数参考

### 转换函数（SELECT 标量）


| 函数                                   | 说明              |
| ------------------------------------ | --------------- |
| `upper(col)`                         | 大写              |
| `lower(col)`                         | 小写              |
| `trim(col)`                          | 去首尾空白           |
| `substring(col, start [, length])`   | 子串（`substr` 同义） |
| `regexp_extract(col, pattern [, g])` | 正则捕获组（默认 g=1）   |
| `regexp_replace(col, pattern, repl)` | 正则替换            |
| `json_extract(col, '$.path')`        | JSONPath 提取     |
| `json_explode(col, '$.path')`        | JSON 数组展开（增行）   |
| `xml_extract(col, '/xpath')`         | XPath 提取        |
| `xml_explode(col, '/xpath')`         | XML 列表展开（增行）    |
| `explode(col, delimiter)`            | 按分隔符展开（增行）      |


嵌套示例：

```sql
explode(json_extract(payload, '$.phonemd5s'), ',')
```

行展开限制：同一 SELECT 中只能使用一个行展开函数。

四则运算：`SELECT col1 + col2, col1 * 2 FROM t`

### 分组 / 聚合函数（GROUP BY）


| 函数                                     | 说明                  |
| -------------------------------------- | ------------------- |
| `count(*)` / `count(1)` / `count(col)` | 计数（`col` 形式排除 NULL） |
| `sum(col)`                             | 求和                  |
| `avg(col)`                             | 平均值                 |
| `min(col)` / `max(col)`                | 最小 / 最大             |


可与 HAVING 联用：

```sql
SELECT customer, count(*) AS n
FROM orders GROUP BY customer HAVING count(*) > 3
```

### 函数示例

```sql
SELECT upper(name) AS u FROM employees LIMIT 3
SELECT json_extract(payload, '$.user.name') AS name FROM t
SELECT customer, count(*) FROM orders GROUP BY customer
```

---

## SQL 示例

```sql
CREATE TEMP TABLE orders OPTIONS(path='data/orders.csv')
SELECT * FROM orders LIMIT 10
SELECT DISTINCT customer FROM orders ORDER BY customer
SELECT l.* FROM l INNER JOIN r ON l.id = r.id
SELECT * FROM part_a UNION ALL SELECT * FROM part_b
SELECT order_id FROM orders TABLESAMPLE (5 ROWS)
INSERT OVERWRITE TABLE dst SELECT * FROM src
DROP TABLE dst
SET elephant.shuffle.partitions = 8
```

