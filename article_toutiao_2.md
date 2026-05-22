# 用 DeepSeek TUI 驱动 Rust 项目开发：从分组子 Pipeline 到 MySQL 数据源

> 记录我如何通过自然语言提示词，在 DeepSeek TUI 中完成一个 Rust + Polars 数据处理流水线的 10+ 次功能迭代。

## 项目背景

[elephant](https://gitee.com/psdnfu/elephant) 是一个 YAML 驱动的 CSV 数据处理流水线，基于 Rust + Polars。最初只有 11 种基础操作（读取、筛选、排序、聚合等），我希望扩展它支持更复杂的数据处理场景。

## 为什么用 DeepSeek TUI

传统 AI 编码助手（如 Copilot）擅长单文件补全，但对于跨多个源文件的架构级改造——新增一个操作需要同时改 `config.rs`、`context.rs`、`operations/mod.rs`、新建 `operations/xxx.rs`、更新文档和示例——经常顾此失彼。DeepSeek TUI 的 Plan → Execute 模式让我可以用自然语言描述需求，它自动完成端到端实现。

## 核心提示词与开发过程

### 阶段一：分组子 Pipeline（group_apply）

**提示词：**
> 对分组功能进行修改；分组完成后可以通过调用子 pipeline 进行处理相关分组数据

这是整个项目最核心的功能扩展。我不满足于 `group_by` 只能做聚合（sum/count），而是想要类似 Pandas `groupby().apply()` 的能力——对每个分组独立执行排序、筛选、写入等操作，最后合并结果。

DeepSeek 先进入 Plan 模式，输出设计方案：

```
新增 group_apply 操作：
1. 按 group_columns 分区
2. 对每个分区执行子 pipeline
3. 合并结果
修改文件：config.rs / context.rs / operations/group_apply.rs / mod.rs
```

然后切换到 Execute 模式，逐个文件实现。最终编译时遇到 Polars 0.46 的 API 差异（`partition_by` 不存在，需要用 `group_by()` + `get_groups()` 迭代），它也自行查文档修复。

### 阶段二：运行配置模式

**提示词：**
> 对子 pipeline 进行运行配置模式

这里补充了并行处理、容错策略等配置：

```yaml
- operation: "group_apply"
  group_columns: ["category"]
  parallel: true              # rayon 并行处理
  max_concurrency: 4          # 最大并发分组数
  on_error: "skip"            # skip 跳过失败 / abort 终止
  pipeline:
    - operation: "sort"
      ...
```

实现中遇到了 Context 线程安全的问题——`rayon::par_iter()` 需要每个线程独立 Context。我只需要说"Context 线程安全性需要处理"，它设计了 `SharedState` 结构体解耦只读状态。

### 阶段三：模板路径

**提示词：**
> 子 pipeline 写入的文件可以使用表达式，使用分组列内容作为分组输出的文件名称

这个需求非常实用——分组后的数据按组名写入独立文件：

```yaml
- operation: "write"
  target:
    path: "output/group_{category}.csv"  # → group_A.csv / group_B.csv
```

DeepSeek 在 `context.rs` 中新增了 `resolve_path_template()` 方法，在 `process_one` 中提取分区第一行的分组键值注入子 Context。

### 阶段四：Remote 连接管理

**提示词：**
> 命令行上添加对应的信息 SFTP、FTP 信息；子命令为 remote；支持 CRUD 子命令，每个信息给一个名称

这个需求从零搭建了一个远程连接配置管理系统：

```sh
elephant remote add myserver --type sftp --host 192.168.1.100 --port 22 --user admin --password secret
elephant remote list
elephant remote show myserver
elephant remote remove myserver
```

配置文件存储在 `~/.elephant/remotes.toml`，支持交互式输入（参数省略时自动提示）和覆盖确认。

**后续提示词：**
> 在添加的过程中要有描述信息
> 如果 remote 中所有参数都是空，使用 input 的方式处理
> 如果添加的 remote 名称已经存在，使用覆盖原有的信息；覆盖之前需要显示原有的内容；并且确认后才允许操作

每次都是小改一句描述，DeepSeek 自动找到对应代码位置修改。

### 阶段五：远程读写——从 curl 命令到 libcurl 静态链接

**提示词：**
> 对流水线中的 read 进行修改，添加根据 remote 中不同类型（SFTP、FTP）读取数据；写入的时候也使用相同的处理方案

最初实现用系统 `curl` 命令调用，用户指出：
> 不要使用外部命令来做处理

于是切换到 `ssh2` + `suppaftp` crate，但编译需要 `libssh2-dev` 头文件。用户再次要求：
> 不使用 libssh2，使用 libcurl，编译的时候将该包编译进入项目

最终方案：`curl` crate + `features = ["static-curl"]`，编译时静态链接 libcurl，运行时零依赖。没有 `libssh2-dev` 也能编译，通过手动下载 deb 包提取头文件解决。

### 阶段六：MySQL 数据源

**提示词：**
> 在 remote 中添加 MySQL 的支持，支持读取以及写入数据

这是最近添加的功能。MySQL 通过 `mysql = "25"` crate 实现，Polars 侧需要自己实现 `vec_to_dataframe` 转换。遇到 mysql 25 API 多次调整（`columns_ref` → `columns()` → 改用 `Row` 遍历），最终编译通过。

### 阶段七：文档

**提示词：**
> 对项目进行扫描重新生成 README.md YAML_REFERENCE.md 以及命令行 help 的内容

每次大功能完成后，用户都会要求重新扫描项目生成完整文档。这保证了 README、YAML 参考文档和 `--help` 输出始终与代码同步。

## 最终成果

### 支持的操作（13 种）

| 操作 | 功能 |
|------|------|
| read | 本地 CSV / 远程 SFTP/FTP / MySQL |
| filter | 12 种操作符 + AND/OR |
| dedup / sample / sort | 去重、取样、排序 |
| group_by | 12 种聚合函数 |
| group_apply | 分组子 pipeline（并行+容错+模板路径） |
| join / union / cast | 连接、合并、类型转换 |
| with_columns / transform | 计算列、13 种列变换 |
| write | 本地 CSV / 远程 SFTP/FTP / bash / MySQL |

### 远程连接 CLI

```sh
$ elephant remote add prod --type mysql --host localhost --user root --path mydb --desc "生产数据库"
$ elephant remote list
名称   类型   主机         端口   用户     描述
prod   mysql  localhost   3306   root     生产数据库
```

### 完整 YAML 示例

```yaml
- operation: "read"
  source:
    type: "mysql"
    remote: "mydb"
    path: "users"
  alias: "data"

- operation: "group_apply"
  group_columns: ["category"]
  pipeline:
    - operation: "sort"
      by: [{ column: "amount", order: "desc" }]
      limit: 3
    - operation: "write"
      target: { type: "csv", path: "output/group_{category}.csv" }
  alias: "top"
```

## 总结

整个项目通过自然语言提示词驱动，完成了：

- **10+ 次功能迭代**（group_apply → 并行/容错 → 模板路径 → remote CRUD → SFTP/FTP → libcurl 静态链接 → MySQL）
- **12 个源文件**、**1000+ 行代码**增量
- **14 个集成测试**始终保持通过
- **3 类文档**（README / YAML 参考 / CLI help）同步更新

关键感受：DeepSeek TUI 的 Plan→Execute 模式在处理跨文件架构变更时特别高效——你只需要描述"做什么"，它会自动完成"在哪改、怎么改、改完后验证"。像 Context 线程安全、Polars API 版本差异、依赖库选择（ssh2 vs libcurl）这类技术决策，也都是在提示词对话中自然解决的。

项目地址：[https://gitee.com/psdnfu/elephant](https://gitee.com/psdnfu/elephant)
