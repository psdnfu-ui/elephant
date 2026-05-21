# elephant

YAML 驱动的 CSV 数据处理流水线，基于 Rust + Polars。

支持本地/远程文件读写（SFTP/FTP）、MySQL 数据源、13 种数据操作、分组子 pipeline、多任务编排。

## 快速开始

```sh
# 编译
cargo build --release

# 创建样例配置
cargo run -- create

# 运行流水线
cargo run -- run pipeline.yaml

# 查看配置参考
cargo run -- help
```

## 基本用法

```sh
elephant run <yaml配置文件>     # 运行流水线
elephant create                  # 创建 pipeline.yaml 样例
elephant help                    # 查看 YAML 配置参考
elephant remote add <NAME> ...   # 管理 SFTP/FTP/MySQL 远程连接
elephant remote list             # 列出所有远程连接
elephant remote show <NAME>      # 显示连接详情
elephant remote remove <NAME>    # 删除连接
```

## 支持的操作类型（13 种）

| # | 操作 | 功能 |
|---|------|------|
| 1 | `read` | 读取 CSV（本地 / 远程 SFTP/FTP）/ MySQL |
| 2 | `filter` | 条件筛选（12 种操作符 + AND/OR 逻辑） |
| 3 | `dedup` | 按列去重 |
| 4 | `sample` | 随机取样（按行数或比例） |
| 5 | `sort` | 多列排序 |
| 6 | `group_by` | 分组聚合（12 种聚合函数） |
| 7 | `group_apply` | 分组子 pipeline（对每个分组独立执行操作） |
| 8 | `join` | 表连接（left/inner/outer/cross） |
| 9 | `union` | 纵向合并多数据集 |
| 10 | `cast` | 列类型转换 |
| 11 | `with_columns` | 计算列（算术表达式） |
| 12 | `transform` | 列变换（13 种动作，支持多动作管道） |
| 13 | `write` | 输出 CSV（本地 / 远程 SFTP/FTP / bash 脚本）/ MySQL |

### 新增特性

- **group_apply**：分组后对每个分组执行子 pipeline，结果纵向合并。支持并行处理、容错策略、`{column}` 模板路径
- **远程文件传输**：read/write 支持 SFTP、FTP 协议，基于 libcurl 静态链接
- **MySQL 数据源**：支持 MySQL 读取和写入

## YAML 顶层结构

```yaml
version: "1.0"                    # 语义版本
name: "pipeline_name"             # 可选
description: "描述"               # 可选

schemas:                          # 可选：全局类型定义
  my_schema:
    id: "i64"
    name: "str"

datasets:                         # 可选：预声明数据集
  lookup:
    type: "csv"
    path: "data/lookup.csv"

pipeline:                         # 操作步骤列表（单 pipeline 模式）
  - operation: "read"
    ...

tasks:                            # 多任务模式（与 pipeline 互斥）
  - name: "task_1"
    pipeline: [...]

execution:                        # 可选：执行配置
  mode: "lazy"                    # lazy | eager | streaming
  temp_dir: "/ssd/tmp"            # spill-to-disk 临时目录
  low_memory: false
  n_threads: 4
  read_chunk_size: 50000
  log_file: "pipeline.log"
  log_level: "info"
  use_temp_files: false           # 每步中间结果写入临时文件
```

## 执行模式

| 模式 | 行为 | 适用场景 |
|------|------|----------|
| `lazy` | 构建查询计划，write 时统一 collect | 默认，中小数据集 |
| `eager` | 每步立即 collect 到内存 | 调试、小数据集 |
| `streaming` | lazy + with_streaming，逐块处理 | 大数据集 |

## SFTP/FTP 远程传输

基于 libcurl，编译时静态链接，无运行时依赖。

```sh
# 添加远程连接
elephant remote add myserver \
  --type sftp --host 192.168.1.100 --port 22 \
  --user admin --password secret --path /data --desc "生产环境"

elephant remote list                  # 列出所有连接
elephant remote show myserver         # 查看详情
elephant remote remove myserver       # 删除连接
```

YAML 中引用：

```yaml
# 远程读取
- operation: "read"
  source:
    type: "csv"
    remote: "myserver"
    remote_path: "/data/input.csv"

# 远程写入
- operation: "write"
  target:
    type: "csv"
    remote: "myserver"
    path: "/data/output.csv"
```

## MySQL 数据源

```sh
# 配置 MySQL 连接
elephant remote add mydb --type mysql --host localhost --port 3306 \
    --user root --password xxx --path mydatabase
```

```yaml
# 从 MySQL 读取（表名或 SQL）
- operation: "read"
  source:
    type: "mysql"
    remote: "mydb"
    path: "users"                    # 表名 → SELECT * FROM users
    # query: "SELECT * FROM users WHERE active=1"  # 或自定义 SQL
  alias: "data"

# 写入 MySQL
- operation: "write"
  target:
    type: "mysql"
    remote: "mydb"
    table: "output_table"
```

## 分组子 pipeline（group_apply）

对每个分组独立执行子 pipeline，类似 Pandas `groupby().apply()`。

```yaml
- operation: "group_apply"
  input: "sales"
  group_columns: ["category"]
  parallel: true                    # 可选：并行处理（默认 false）
  on_error: "skip"                  # 可选：skip 跳过 / abort 终止
  pipeline:
    - operation: "sort"
      by: [{ column: "amount", order: "desc" }]
      limit: 3
    # {category} 自动替换为分组值
    - operation: "write"
      target: { type: "csv", path: "output/group_{category}.csv" }
  alias: "top_per_category"
```

## 多任务编排

```yaml
tasks:
  - name: "load"
    pipeline:
      - operation: "read"
        source: { type: "csv", path: "data/input.csv" }
        alias: "raw"
      - operation: "sort"
        by: [{ column: "amount", order: "desc" }]
        alias: "sorted"

  - name: "aggregate"
    pipeline:
      - operation: "group_by"
        input: "load:sorted"          # 跨任务引用
        group_columns: ["category"]
        aggregations:
          - { column: "amount", function: "sum", alias: "total" }
```

## 项目结构

```
.
├── Cargo.toml
├── README.md
├── YAML_REFERENCE.md           # 完整 YAML 配置参考（编译内置）
├── examples/                   # 示例 YAML 配置
├── src/
│   ├── main.rs                 # CLI 入口
│   ├── lib.rs                  # 库入口
│   ├── config.rs               # YAML 类型定义
│   ├── context.rs              # 运行时上下文
│   ├── executor.rs             # 执行引擎
│   ├── error.rs                # 错误类型
│   ├── types.rs                # 类型映射
│   ├── remote.rs               # 远程连接管理（CRUD）
│   ├── remote_io.rs            # SFTP/FTP/MySQL 传输
│   └── operations/             # 13 种操作模块
└── tests/
    ├── integration.rs          # 集成测试
    └── fixtures/               # 测试数据
```

## 依赖

- **Polars 0.46**：高性能 DataFrame 引擎
- **curl**（静态链接）：SFTP/FTP 远程传输
- **mysql**：MySQL 数据库连接
- **clap**：CLI 参数解析
- **rayon**：并行处理
- **indicatif**：进度条
- **serde / serde_yaml / serde_json / toml**：序列化
