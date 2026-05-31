# Elephant — 项目架构

> Spark-SQL CLI + CSV/Parquet 数据处理，基于 Rust + Arrow 54 + Parquet 54。
>
> 版本：v0.15.0

---

## 1. 项目结构（4 子项目 — Spark 模型）

```
elephant-cli/        # elephant sql + elephant remote
elephant-session/    # ElephantSession, session.sql(), DataFrame, sql/engine, physical ops, runtime
elephant-storage/    # CSV/Parquet I/O + 加密 + 远程（DataReader/DataWriter）
elephant-common/     # error / FileSet / encoding / physical IR config
```

用户入口：`elephant sql` → `session.sql()` → `sql/engine` → physical ops → FileSet。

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
7. SQL 语句经 planner 物化为 FileSet；physical 层单线程调度各 op

**典型 SQL 流水线：**

```sql
CREATE TEMP VIEW src AS SELECT * FROM '/data/input.csv';
CREATE TEMP VIEW filtered AS SELECT * FROM src WHERE region = 'CN';
INSERT OVERWRITE TABLE output SELECT * FROM filtered ORDER BY date;
```

---

## 3. 算子清单

### 入口


| #   | 算子     | 分片   | 说明                              |
| --- | ------ | ---- | ------------------------------- |
| 1   | `read` | 大小分片 | 窗口化流式读取 → shard，支持 `dataset` 引用 |


### 不依赖 key（1:1 透传）


| #   | 算子             | 说明          |
| --- | -------------- | ----------- |
| 3   | `filter`       | 条件筛选，逐片处理   |
| 6   | `sample`       | 随机取样        |
| 7   | `cast`         | 类型转换        |
| 8   | `rename`       | 列重命名        |
| 12  | `transform`    | 管道变换，12 种动作 |
| 13  | `fill_null`    | 空值填充        |
| 14  | `with_columns` | 计算列         |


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
elephant-ops/src/operations/transform/
├── mod.rs           — TransformOp 入口 + execute
├── compile.rs       — TransformDef → CompiledTransform 编译
├── pipeline.rs      — apply_transforms 管道编排
├── apply.rs         — apply_one_transform 单列变换
├── actions.rs       — apply_action 12 种原子动作
├── regex_extract.rs — apply_regex_extract 捕获组提取
└── explode.rs       — apply_explode 多行拆分
```

### Transform 动作（12 种）


| 动作            | 说明        |
| ------------- | --------- |
| md5           | MD5 哈希    |
| sha256        | SHA256 哈希 |
| uppercase     | 大写        |
| lowercase     | 小写        |
| trim          | 去空格       |
| replace       | 正则替换      |
| substring     | 子串        |
| concat        | 多列拼接      |
| format        | 模板替换      |
| split         | 按分隔符拆分    |
| explode       | 按分隔符拆多行   |
| regex_extract | 捕获组提取多列   |
| regex_replace | 正则分组替换    |
| json_extract  | JSONPath 提取 |
| json_explode  | JSON 数组展开  |
| xml_extract   | XPath 提取    |
| xml_explode   | XPath 节点展开  |

SQL SELECT 函数：`regexp_extract`、`regexp_replace`、`json_extract`、`json_explode`、`xml_extract`、`xml_explode`、`explode`。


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


| 格式              | 处理        |
| --------------- | --------- |
| UTF-8 (无 BOM)   | 直通        |
| UTF-8 + BOM     | 去 BOM     |
| UTF-16 LE + BOM | 转 UTF-8   |
| UTF-16 BE + BOM | 转 UTF-8   |
| Latin-1         | 逐字节转 char |


---

## 7. 配置层级


| 层级          | 位置                                                    |
| ----------- | ----------------------------------------------------- |
| 运行时配置       | `SET elephant.*` 或 builder `.config()`                |
| physical IR | `elephant-common::config` — `Step`, `SourceDef` 等（内部） |


