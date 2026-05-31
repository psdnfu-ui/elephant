# 我在 DeepSeek 终端里用 AI 写了一个数据库引擎

> 不用 JDK、不用 Hadoop，一个 15MB 二进制，打完收工。
>
> 更离谱的是——2.4 万行 Rust、126 次 commit，**全程在黑窗口里完成，没打开过一次 VS Code。**
>
> 版本 v0.16.1 ｜ 2026-05-31

---

你有没有遇到过——

想在本地快速分析几个 CSV 文件，结果 Spark 启动花了 30 秒，JVM 吃了 4GB 内存，然后报了个 `ClassNotFoundException`。

我受够了。

于是我在 DeepSeek 的终端界面里，用 Rust 从零写了一个 Spark-SQL 兼容的数据处理工具。

它叫 **Elephant**（大象）。

4 个 crate，134 个源文件，**24,141 行代码，126 次提交**。

全部在 DeepSeek TUI 的黑窗口里完成。

---

## 一句话介绍

**一个单二进制、零依赖、支持 Spark-SQL 的命令行数据处理引擎。**

```bash
# 导入 CSV
elephant sql "CREATE TABLE orders OPTIONS(path='data/orders.csv')"

# 写 SQL
elephant sql "SELECT customer, count(*) FROM orders GROUP BY customer LIMIT 10"

# 交互式终端
elephant sql --tui
```

不需要 Spark、不需要 Hadoop、不需要 Docker。`cargo install` 就跑。

---

## 全程 DeepSeek TUI 开发

这个项目的整个开发过程，**我没用过传统 IDE。**

所有代码都在 DeepSeek 的终端界面里完成。不是"偶尔用 AI 补全两行"——而是让 AI 当你的架构师、程序员、测试、审核，你只管提需求和拍板。

### 四个 AI 角色，组了一个虚拟团队

在 `.codewhale/` 下配置了四个角色：

- 🏗️ **设计管理（DM）**：需求分析、任务拆分、版本管理、最终验收
- 💻 **开发人员**：按 trait 接口实现，仅依赖接口不依赖具体实现
- 🧪 **测试人员**：功能验证、接口隔离测试、回归测试
- 🔍 **代码审核**：接口合规审查，违规一票否决打回

开发流水线：**我提需求 → DM 拆分 → 开发写代码 → 测试验证 → 审核审查 → DM 验收发布**。

每一步都有门禁，每一步都有检查清单。DM 不写代码，开发不审接口，测试不跳过回归——**一个完整的软件工程流程，跑在终端黑窗口里。**

### 500+ 行规范文件管住全局

- `instructions.md`（54 行）—— 架构与开发规范
- `restrictions.md`（102 行）—— 接口隔离、执行限制、角色权限
- `workflow.md`（355 行）—— 五阶段门禁流程
- `agents/` 下 4 个 yaml —— 每个角色的行为定义

定义了 4 子项目的接口边界、17 种算子的分片策略、Streaming-only 的执行约束。AI 读规范理解项目，然后按角色分工协作。**你不需要记住所有规则——AI 帮你记，AI 帮你查。**

---

## 为什么不用 Spark？

Spark 是好东西——当你数据 PB 级、集群 100 个节点的时候。

但大部分人的"大数据"其实就几 GB。用 Spark 就像开卡车买菜——**启动比干活还慢。**

- **启动时间**：Spark 15-30 秒 → Elephant <0.1 秒
- **内存占用**：Spark 2-4 GB → Elephant 几十 MB
- **部署方式**：Spark 要 JDK + 发行版 → Elephant 单个二进制
- **CSV/Parquet**：都支持
- **SQL 语法**：Spark-SQL 完整 → Elephant 核心子集

Elephant 的思路：**用现代单机性能，覆盖 90% 的日常数据处理。**

---

## 架构：四层，流式，分片

四层设计，按 Spark 模型来：

- `elephant-cli`：命令行入口（sql + TUI + run + env + remote）
- `elephant-session`：核心运行时（SQL 引擎 + 物理算子 + 流水线）
- `elephant-storage`：存储插件（CSV/Parquet + 远程 + 加密）
- `elephant-common`：基础库（类型系统 + 分片引擎 + 错误处理）

**四个关键设计决策：**

1. **纯流式**——没有 lazy/eager，streaming 到底，内存只跟最大分片有关
2. **分片三分法**——read 大小分片 → key 无关算子 1:1 透传 → key 依赖算子先 collect 重分布
3. **中间格式全 Parquet**——告别 CSV 字符串编码损耗，列类型原生保留
4. **存储插件化**——`DataReader`/`DataWriter` trait，随时扩展新格式

---

## 17 种算子，覆盖全套 ETL

三类算子，各司其职：

**入口**：`read` 窗口化流式读取，自动分片

**透传（1:1，不需要重分片）**：`filter` 筛选、`cast` 类型转换、`rename` 重命名、`sample` 随机取样、`fill_null` 空值填充、`with_columns` 计算列、`transform` 管道变换

**重分片后操作（依赖 key）**：`collect` 合并重分布 → `sort` 排序、`dedup` 去重、`join` 连接、`group_by` 分组聚合、`group_apply` 分组子流水线

**汇聚/出口**：`union` 多源合并、`write` 输出 CSV/Parquet

12 种 transform 动作：md5/sha256 哈希、正则提取替换、JSON/XML 路径解析、行展开...

每种算子在自己分片上 **rayon 并行跑**，单机多核吃满。

---

## SQL 引擎：手写 Spark-SQL 兼容

基于 `sqlparser-rs` 的完整链路：

**SQL 字符串 → Parser → AST → Planner → LogicalPlan → Physical Ops → FileSet**

**支持的语句**：

- `SELECT`：WHERE / JOIN / GROUP BY / HAVING / ORDER BY / LIMIT / DISTINCT / UNION / TABLESAMPLE
- `CREATE TABLE`：CSV/Parquet 导入，自动分片入库
- `CREATE VIEW`：基于已有表的视图定义
- `INSERT OVERWRITE/INTO`：查询结果写入导出
- `SHOW TABLES` / `DESCRIBE`：元数据查询
- `SET`：运行时配置，持久化到 env.toml

**函数库**：`upper`、`lower`、`trim`、`substring`、`regexp_extract`、`json_extract`、`xml_extract`、`explode`、`count`、`sum`、`avg`、`min`、`max`...

---

## TUI：命令行里的数据库客户端

`elephant sql --tui` 打开一个完整的终端交互界面：

- `F5` / `Ctrl+G` 执行 SQL
- `↑↓` 命令历史
- `Alt+↑↓` 滚动输出
- 内置 `help`、`show tables`、`show function`、`drop table`、`clean cache`

像 `psql` 和 `spark-shell` 的结合体，但不需要连任何服务端。

---

## 编程 API：也能当库用

```rust
let session = ElephantSession::builder()
    .workspace("./.workspace")
    .build()?;

session.sql("CREATE TABLE orders OPTIONS(path='data/orders.csv')")?;

match session.sql("SELECT * FROM orders LIMIT 5")? {
    SqlResult::DataFrame(df) => { /* 直接拿 DataFrame */ }
    _ => {}
}
```

DataFrame API：`.filter()`、`.select()`、`.join()`、`.group_by().count()`、`.write().parquet()`... 写过 Spark 基本上零学习成本。

---

## 让人舒服的细节

1. **编码自动处理**——UTF-8 BOM、UTF-16 LE/BE、Latin-1 全自动转 UTF-8，不用 `iconv`
2. **远程数据源**——内置 SFTP/FTP，`elephant remote add` 配置，SQL 直接读远程
3. **加密支持**——AES-GCM 加解密，敏感数据落盘即加密
4. **断点续跑**——YAML 流水线 checkpoint，中断后 `--resume` 继续
5. **一键发版**——`./bump-version.sh` 同步 22 个文件版本号

---

## 诚实地说一下局限

Elephant 不是 Spark 替代品：

- 不分布式——单机工具，不能横向扩展
- SQL 是子集——没有窗口函数、CTE、子查询嵌套
- JOIN 有限——不支持 FULL/CROSS JOIN、非等值 JOIN
- 行展开限制——单 SELECT 只能一个 explode

定位很清晰：**单机数据处理的第一道工序**。

服务器上有个 20GB 的 CSV/Parquet，想快速探索、清洗、聚合、导出——Elephant 是最快的选择。

---

## 开源与社区

- 🛠️ **开发方式**：全程 DeepSeek TUI + 四角色 AI Agent
- 📦 **仓库**：GitHub 开源，MIT 协议
- 🏷️ **版本**：v0.16.1（2026-05-31），126 次提交
- 📏 **代码**：24,141 行 Rust，134 个源文件
- 🧪 **测试**：59 个 YAML 流水线 + 完整集成测试
- 🔄 **流程**：DM → 开发 → 测试 → 审核 → DM 验收，五阶段门禁

欢迎 star、PR、提 issue。

---

## 写在最后

我们活在一个"大数据"被过度神话的时代。

好像不上一套 Spark + Kafka + Flink，就不配处理数据。

但真实世界大多是"小数据"——几 GB 日志、几百 MB 的 CSV、几十个 Parquet 分区。这些场景，一个 15MB 的 Rust 二进制比任何集群更快、更省、更简单。

更值得说的是——这个项目证明了一件事：

**一个人 + 一个终端 + DeepSeek AI = 一个完整的数据库引擎。**

不需要团队，不需要 IDE，不需要离开命令行。你知道要什么，AI 帮你变成代码、测试、文档，然后帮你审查、发布。

下次有人说"这个得上 Spark"——

**"不用，我有个大象。"** 🐘

---

*基于 Elephant v0.16.1 完整代码审查撰写。2026 年 5 月 31 日。*
