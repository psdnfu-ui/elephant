# 3天，0行手写代码，我用 DeepSeek TUI 做了个 Rust 数据处理引擎

> 全程不用写一行代码，靠一个终端里的 AI 对话窗口，3 天交付了一个支持 13 种操作、远程 SFTP/FTP/MySQL 数据源的 YAML 驱动 CSV 流水线工具。

## 先说结果

最终做出来的东西叫 **elephant**——一个纯 Rust 的命令行工具。使用方式简单到离谱：

```bash
elephant run pipeline.yaml    # 跑流水线
elephant create               # 生成配置模板
elephant help                 # 查看文档
elephant remote add ...       # 管理远程连接
```

你只需要写一个 YAML 文件描述数据处理流程：

```yaml
pipeline:
  - operation: "read"
    source: { type: "csv", path: "sales.csv" }
    alias: "raw"

  - operation: "filter"
    conditions:
      - { column: "amount", op: "gt", value: 0 }

  - operation: "group_by"
    group_columns: ["category"]
    aggregations:
      - { column: "amount", function: "sum", alias: "total" }

  - operation: "write"
    target: { type: "csv", path: "output/result.csv" }
```

然后一行命令跑完。一行 Python 代码都不用写，一个 Spark 集群都不用搭。

支持 13 种操作，覆盖读、写、筛选、去重、取样、排序、分组聚合、分组子流水线、表连接、合并、类型转换、计算列、列变换。数据源方面，除了本地 CSV，还支持远程 SFTP、FTP 和 MySQL——所有远程连接通过 `remote` 子命令统一管理，基于 libcurl 静态链接编译，扔到服务器上就能跑。

**关键是，整个项目 8000+ 行 Rust 代码，我一行都没亲手写。全是通过 DeepSeek TUI 用自然语言对话生成的。**

下面按时间线复盘整个过程，附上每阶段实际使用的提示词。

---

## 第 0 天：从空目录到跑通第一条流水线

在正式开干之前，我给了 deepseek-tui 第一个提示词，大概是这个意思：

> 创建一个 Rust 项目，用 Polars 做 CSV 数据处理。用 YAML 作为配置语言。支持的操作：read、filter、sort、group_by、join、union、cast、with_columns、transform、write。

就这一句话。deepseek-tui 直接输出了一个完整项目：

- **config.rs**：YAML → Rust 结构体的完整类型系统
- **context.rs**：数据集注册中心，支持别名和隐式传递
- **executor.rs**：执行引擎，支持 lazy/eager/streaming 三种模式
- **operations/**：10 个操作模块，每个独立文件
- **Cargo.toml**：polars、serde、clap、rayon、indicatif 全部配好

编译通过，跑通。从读 CSV 到筛选到排序到分组聚合到写出，全链路打通。后续所有功能都是在这个骨架上叠加。

> **第一个经验**：起步阶段，描述"做什么"而不是"怎么做"。deepseek-tui 自己会设计项目结构。

---

## 第 1 天：Transform 狂飙 + 测试文档自动化

### 提示词驱动：13 种列变换 + 多动作管道

项目初始的 transform 只有基础动作，我嫌不够用，开始"疯狂提需求"：

> 添加 switch case 处理

搞定。接着提出更核心的需求：

> 允许对同一个字段多次处理 根据 yaml 配置顺序做处理，第一次的结果给到后续使用，这种过程依次传导

这就是"操作管道"的核心理念——前一步的输出自动成为后一步的输入。deepseek-tui 实现了 `actions` 数组，多个动作按顺序执行，结果依次传导。

然后是一连串"追加需求"：字段拆分（字符串/JSON/XML → 多列）、多层嵌套拆分、拆分多行（explode）、列格式化、科学计数法支持、无表头读写、导出字段选择、写入/读取日志记录、去重操作（新增 `dedup`）。

每一次都是自然语言一句话，deepseek-tui 自动定位代码位置、修改实现、编译验证。

### 一次"梭哈"：测试 + 审计 + 文档

在所有功能都跑通之后，我给了这条"综合指令"：

> 生成整体测试用例每个环节都要做对应的测试。检查测试用户是否对所有情况都做了处理，如果没有添加测试用例。对代码做审计和 readme 进行对比给出代码审计结果。出对应的 yaml 配置详解解释。生成当前命令的 skills 方便使用。

deepseek-tui 一次性输出了：
- 14 个集成测试用例
- AUDIT.md 代码审计报告
- YAML_REFERENCE.md 完整文档
- 一个 skill 文件并自动安装到 `~/.deepseek/skills/`

> **第二个经验**：在关键节点，把"测试 + 审计 + 文档"打包一次性提。AI 会在审计过程中发现缺失的测试和文档，然后自补全。

### CLI 框架搭建

> 命令行执行 添加子命令 help, create, run；help 显示 YAML_REFERENCE.md 中的内容并且将 YAML 内容放到代码中编译不使用外部文档

`help` 命令的文档直接通过 `include_str!` 编译进二进制。这意味着工具不依赖任何外部文档，拷到任何服务器上都能自解释。

**第 1 天成果**：操作类型从 10 种增长到 11 种，transform 从几个基础动作扩展到 13 种动作 + 多动作管道，CLI 框架完善，14 个测试全部跑通。

---

## 第 2 天：性能优化 + 分组子流水线

### sample 操作：一句话加一个新功能

> 添加随机获取行的处理

deepseek-tui 先用内置的 `explore` 子代理扫描了项目结构，然后新增 `sample` 操作——支持按行数（`n`）和按比例（`fraction`）取样，还支持固定种子可重现。操作总数达到 12 种。

### 临时文件模式：架构级改动

> 每一步操作都要生成对应的结果临时文件，来减少内存的使用。当整体完成处理后清理临时文件。以上操作可以在 execution 中进行配置。

deepseek-tui 修改了整个执行引擎——每一步运算完成后自动写入临时 CSV，下一步从文件读取而不是持有 DataFrame。配置开关放在 `execution.use_temp_files`。

这相当于让 2GB 内存的机器也能跑 50GB 的 CSV。而且整个过程对用户透明，只需要一行 YAML 配置。

### group_apply：最核心的功能

> 对分组功能进行修改；分组完成后可以通过调用子 pipeline 进行处理相关分组数据

这是 Pandas `groupby().apply()` 的等效实现。deepseek-tui 先进入 Plan 模式：

```
新增 group_apply 操作：
1. 按 group_columns 分区
2. 对每个分区执行子 pipeline
3. 合并结果
修改文件：config.rs / context.rs / operations/group_apply.rs / mod.rs
```

Plan 通过后，逐个文件实现。编译时遇到 Polars 0.46 的 API 差异（`partition_by` 不存在），deepseek-tui 自己查文档切到 `group_by()` + `get_groups()` 迭代的方式修好。

> 对子 pipeline 进行运行配置模式

补充了并行处理（rayon）、容错策略（`on_error: skip/abort`）、最大并发数。实现中遇到 Context 线程安全问题，deepseek-tui 自己设计了 `SharedState` 结构体解耦只读状态。

> 子 pipeline 写入的文件可以使用表达式，使用分组列内容作为分组输出的文件名称

`write` 路径支持 `{column}` 模板："output/group_{category}.csv" → "output/group_A.csv"。非常实用。

> 项目名称修改成 elephant

全局重命名，一个不漏。

**第 2 天成果**：操作 12→13 种，spill-to-disk 降低内存，group_apply 支持并行+容错+模板路径。项目从"能跑"升级为"高性能+灵活分组"。

---

## 第 3 天：远程连接 + MySQL + 最终交付

### remote 子命令：交互式连接管理

> 命令行上添加对应的信息 SFTP,FTP 信息；子命令为 remote；支持 CRUD 子命令，每个信息给一个名称

从零搭建了一个远程连接管理器，配置存储在 `~/.elephant/remotes.toml`。支持 add/list/show/remove 四个子命令。

然后是一连串增强：

> 在添加的过程中要有描述信息
> 如果 remote 中所有参数都是空 使用 input 的方式处理
> 如果添加的 remote 名称已经存在使用覆盖原有的信息；覆盖之前需要显示原有的内容；并且确认后才允许操作
> show 命令对密码进行大码

每次都是一句话，deepseek-tui 自动找到对应代码位置修改。

### 远程读写 + 技术选型迭代

> 对流水线中的 read 进行修改 添加根据 remote 中不同类型(sftp,ftp)读取数据；写入的时候也使用相同的处理方案

远程读写的最初实现用了系统 `curl` 命令。但我发现这样依赖外部工具不够优雅，于是：

> 不要使用外部命令来做处理

deepseek-tui 切成 `ssh2` + `suppaftp` 两个 Rust crate。但编译需要 `libssh2-dev`，服务器上没有……

> 不使用 libssh2 使用 libcurl 编译的时候将该包编译进入项目

最终方案：`curl` crate + `features = ["static-curl"]`。libcurl 直接编译进二进制，运行时零依赖。部署只需要一个可执行文件。

### MySQL 接入

> 在 remote 中添加 mysql 的支持 支持读取以及写入数据

增加 `mysql = "25"` crate。读取时执行 SQL 查询并转为 Polars DataFrame，写入时遍历 DataFrame 生成 INSERT 语句批量执行。

### 最终交付

> 对项目进行扫描重新生成 readme.md YAML_REFERENCE.md 以及命令行 help 的内容
> 提交代码；新的版本号为 v0.4.1

所有文档重新扫描生成，代码提交，tag 打好。

**第 3 天成果**：远程支持 SFTP/FTP/MySQL 三大数据源，全部通过 remote 子命令统一管理，libcurl 静态链接。项目从本地工具升级为生产级数据处理引擎。

---

## 关键技巧总结

### 1. 把错误原样贴给它

编译报错、运行日志，直接复制粘贴。deepseek-tui 自己排查原因、修复代码、重新编译验证。

### 2. 一次丢多个需求

一条消息里塞 3-4 个子功能，让它自动分解执行。比拆分多条消息更高效。

### 3. 说"什么"不是"怎么"

不要说"在 config.rs 加一个字段"，要说"给 remote 添加描述信息"。deepseek-tui 自己判断改哪些文件。

### 4. 审计 + 文档 + 测试一起做

在关键节点一次性触发。AI 会在审计过程中自发现遗漏的测试和文档缺口。

### 5. 迭代改需求，先做增量

不要说"重做"，要说"在上次的基础上修改 XX"。通过 `/compact` 保持上下文。

### 6. 命名也交给它

全局重命名（项目名、crate 名、文档引用、测试代码）一把梭，不错不漏。

---

## 踩过的坑

1. **500 轮后记忆衰退**：超过 500 轮对话后，deepseek-tui 会忘记早期设计决策。解决方案是及时 `/compact`。

2. **API 版本差异**：Polars 0.46 和最新版 API 不兼容，deepseek-tui 有时生成老版本调用。好在报错后它能自己修。

3. **不会主动质疑设计**：deepseek-tui 忠实执行你的每一条指令。架构方向的决策还是需要自己把关。

4. **交互式命令测试麻烦**：remote 的交互式输入（密码提示、覆盖确认）用 shell 测试比较绕，建议直接用二进制 + 管道测试。

---

## 总结

| 维度 | 数据 |
|------|------|
| 开发周期 | 约 3 天密集开发 |
| 对话轮次 | ~3,500 轮 |
| 代码量 | 8,000+ 行 Rust |
| 操作类型 | 10→13 种 |
| 数据源 | 本地 CSV / SFTP / FTP / MySQL |
| 测试覆盖 | 14 个集成测试 |
| 部署方式 | 静态链接，单文件部署 |
| 最终版本 | v0.4.1 |

**最核心的感受：把 DeepSeek TUI 当成一个不知疲倦的初级工程师。** 你描述业务需求，它负责代码→编译→测试→文档的闭环。你只需要做两件事：做技术决策，以及验证结果。

---

项目已开源（MIT License），欢迎 Star ⭐：  
👉 [https://gitee.com/psdnfu/elephant](https://gitee.com/psdnfu/elephant)

如果你也在用 AI 做开发，评论区聊聊你的体验？
