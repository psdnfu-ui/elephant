# Elephant — 项目架构

> Spark-SQL CLI + CSV/Parquet 数据处理，基于 Rust + Arrow 54 + Parquet 54。
>
> 版本：v0.16.3

---

## 1. 项目结构（4 子项目 — Spark 模型）

```
elephant-cli/        # run + sql (--tui) + env + remote
elephant-session/    # ElephantSession, session.sql(), pipeline/, sql/engine, physical/, runtime/
elephant-storage/    # CSV/Parquet I/O + 加密 + 远程（DataReader/DataWriter）
elephant-common/     # error / FileSet / encoding / config IR (Step, PipelineConfig, ...)
```

**双入口：**

```
elephant sql  → session.sql() → sql/engine planner → physical ops → FileSet
elephant run  → pipeline/runner → execute_step (legacy) + sql 步骤 → session.sql()
```

详见 [elephant-session/ELEPHANT_SESSION.md](elephant-session/ELEPHANT_SESSION.md)。

---

## 2. 执行模型：线性流式 + 分片策略

全部算子单线程线性执行，分片策略分三类：

```
                     ┌─ 不依赖 key 的算子 ─┐
                     │ filter, cast, rename │
                     │ transform, sample    │
                     │       1:1 透传       │
                     └──────────────────────┘
                                     │
┌──────┐          ┌──────────────┐   │   ┌──────────────────────────┐
│ read │─────────→│   collect     │───┼──→│ 依赖 key 的算子            │
│ 大小  │         │ directories   │       │ dedup, sort, group_by    │
│ 分片  │         │ shard_by hash │       │ join                     │
└──────┘         │ 合并 + 重分布   │       │ 片内独立操作               │
                  └──────────────┘       └──────────┬───────────────┘
                                                     │
                                                     ▼
                                              ┌──────────┐
                                              │  write   │
                                              │  merge   │
                                              └──────────┘
```

**规则：**

1. `read` 严格按大小分片 — 无 hash，纯窗口化流式
2. 不依赖 key 的算子 — 1:1 透传，粒度继承 read
3. 依赖 key 的算子 — 先用 `collect` + `shard_by` hash 重分布，再片内操作
4. `collect` 仅使用 FileSet，不访问 Dataset
5. `read` 可通过 `dataset` 字段引用预定义数据源
6. 全部算子单线程执行，后续可按 shard 粒度开并行
7. SQL 语句经 planner 物化为 FileSet；YAML `operation: sql` 同样走 `session.sql()`

**典型 SQL 流程：**

```sql
CREATE TABLE src OPTIONS(path='data/input.csv');
CREATE TEMP VIEW filtered AS SELECT * FROM src WHERE region = 'CN';
INSERT OVERWRITE TABLE output SELECT * FROM filtered ORDER BY date;
```

---

## 3. 算子清单（17 种，含 YAML sql）

### 入口


| #   | 算子     | 分片   | 说明                                           |
| --- | ------ | ---- | -------------------------------------------- |
| 1   | `read` | 大小分片 | 窗口化流式读取 → shard，支持 `dataset` 引用              |
| 17  | `sql`  | —    | YAML 专用：调用 `session.sql()`，SELECT 可物化为 alias |


### 不依赖 key（1:1 透传）


| #   | 算子             | 说明        |
| --- | -------------- | --------- |
| 3   | `filter`       | 条件筛选，逐片处理 |
| 6   | `sample`       | 随机取样      |
| 7   | `cast`         | 类型转换      |
| 8   | `rename`       | 列重命名      |
| 12  | `transform`    | 管道变换，多种动作 |
| 13  | `fill_null`    | 空值填充      |
| 14  | `with_columns` | 计算列       |


### 依赖 key（需先 collect hash 重分布）


| #   | 算子            | 说明           |
| --- | ------------- | ------------ |
| 4   | `sort`        | 多字段排序，片内操作   |
| 5   | `dedup`       | 多字段去重，片内操作   |
| 11  | `join`        | 表连接，hash 对齐  |
| 15  | `group_by`    | 多字段分组聚合，片内操作 |
| 16  | `group_apply` | 分组子 pipeline |


### 汇聚


| #   | 算子        | 类型      | 说明                            |
| --- | --------- | ------- | ----------------------------- |
| 9   | `collect` | hash 分片 | directories 合并 / shard_by 重分布 |
| 10  | `union`   | 合并      | 纵向合并多源                        |


### 出口


| #   | 算子      | 说明                             |
| --- | ------- | ------------------------------ |
| 2   | `write` | merge FileSet → CSV/Parquet 输出 |


---

## 4. Transform 模块结构

```
elephant-session/src/physical/operations/transform/
├── mod.rs           — TransformOp 入口 + execute
├── compile.rs       — TransformDef → CompiledTransform 编译
├── pipeline.rs      — apply_transforms 管道编排
├── apply.rs         — apply_one_transform 单列变换
├── actions.rs       — apply_action 原子动作
├── regex_extract.rs — apply_regex_extract 捕获组提取
└── explode.rs       — apply_explode 多行拆分
```

### Transform 动作（YAML transform / 部分与 SQL 重叠）


| 动作                                                      | 说明                         |
| ------------------------------------------------------- | -------------------------- |
| md5 / sha256                                            | 哈希（仅 YAML transform，非 SQL） |
| uppercase / lowercase / trim                            | 字符串                        |
| replace / substring / concat / format / split           | 字符串                        |
| explode / regex_extract / regex_replace / regex_explode | 行展开                        |
| json_extract / json_explode / xml_extract / xml_explode | 结构化                        |


SQL SELECT 函数：`upper`、`lower`、`trim`、`substring`、`regexp_extract`、`regexp_replace`、`json_extract`、`json_explode`、`xml_extract`、`xml_explode`、`explode` 等。

---

## 5. FileSet 分片引擎


| 方法                                                         | 用途           |
| ---------------------------------------------------------- | ------------ |
| `write_shards_sized(batches, rows, bytes, dir, prefix, n)` | 按行数/字节数分片    |
| `write_hash_shards(batches, cols, n, dir, prefix)`         | 按列 hash 分片   |
| `read_one(path)`                                           | 读取单个 Parquet |
| `par_read()`                                               | 并行读取所有分片     |
| `read_all()`                                               | 串行读取所有分片     |
| `schema_columns()`                                         | 从首个分片读取列名    |


---

## 6. 编码处理

`elephant-common/src/encoding.rs` — 统一编码转换：


| 格式                 | 处理        |
| ------------------ | --------- |
| UTF-8 (无 BOM)      | 直通        |
| UTF-8 + BOM        | 去 BOM     |
| UTF-16 LE/BE + BOM | 转 UTF-8   |
| Latin-1            | 逐字节转 char |


---

## 7. 配置层级


| 层级             | 位置                                                                 |
| -------------- | ------------------------------------------------------------------ |
| 工作区 env        | `{workspace}/env.toml` — `elephant env` / SQL `SET`                |
| YAML execution | `PipelineConfig.execution` — 可被 CLI `--workspace` 等覆盖              |
| physical IR    | `elephant-common::config` — `Step`, `PipelineConfig`, `CliRunArgs` |
| 运行时            | `SET elephant.*` 或 builder `.config()`                             |


---

