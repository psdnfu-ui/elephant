//! elephant — YAML 驱动的 CSV 数据处理流水线。
//!
//! 使用方法：
//! ```sh
//! elephant run pipeline.yaml         # 运行流水线
//! elephant create                    # 创建基础样例
//! elephant help                      # 查看 YAML 配置参考
//! ```

mod config;
mod context;
mod crypto;
mod decompress;
mod error;
mod executor;
mod operations;
mod remote;
mod remote_io;
mod types;

use clap::{Parser, Subcommand};
use std::io::Write;
use std::path::PathBuf;

/// YAML_REFERENCE.md 内容编译到二进制中，不依赖外部文档。
const YAML_REFERENCE: &str = include_str!("../YAML_REFERENCE.md");

const SAMPLE_YAML: &str = r##"# elephant 基础样例配置
# 运行: elephant run pipeline.yaml
version: "1.0"
name: "basic_sample"
description: "基础数据处理流水线样例"

# ── 多任务模式（替换 pipeline 段）──
# tasks:
#   - name: "task_1"
#     enable: true                    # 默认 true，设为 false 跳过执行
#     pipeline: [...]

# ── 可选：全局类型定义 ──
# schemas:
#   my_schema:
#     id: "i64"
#     name: "str"
#     amount: "f64"

# ── 可选：预声明数据集（支持通配符 + 压缩）──
# datasets:
#   lookup:
#     type: "csv"
#     path: "data/lookup.csv"
#   # 通配符读取目录下所有 zstd 压缩的 CSV
#   archive:
#     type: "csv"
#     path: "data/*.csv.zst"
#     compression: "zstd"
#     glob: true
#     align_columns: true             # 不同文件的列自动对齐

pipeline:
  # 步骤 1: 读取 CSV 数据
  - operation: "read"
    source:
      type: "csv"
      path: "data/input.csv"           # 修改为你的数据文件路径
      has_header: true
      separator: ","
      # schema: "my_schema"            # 可选：引用全局 schema
    alias: "src"
  # 或引用预声明数据集：
  # - operation: "read"
  #   dataset: "lookup"
  #   alias: "lkp"

  # 步骤 2: 条件筛选
  - operation: "filter"
    input: "src"
    logic: "and"
    conditions:
      - column: "amount"
        op: "gt"                       # eq|neq|gt|gte|lt|lte|between|isin|contains|startswith|endswith|regex
        value: 0

  # 步骤 3: 排序
  - operation: "sort"
    by:
      - column: "amount"
        order: "desc"                  # asc | desc
    limit: 100
    alias: "sorted"

  # 步骤 4: 输出
  - operation: "write"
    input: "sorted"
    target:
      type: "csv"
      path: "output/result.csv"

# ── 更多操作示例 ──
#   # 去重
#   - operation: "dedup"
#     subset: ["email"]
#     keep: "first"
#
#   # 随机取样
#   - operation: "sample"
#     n: 100                           # 或 fraction: 0.1
#     seed: 42
#
#   # 分组聚合
#   - operation: "group_by"
#     group_columns: ["category"]
#     aggregations:
#       - { column: "amount", function: "sum", alias: "total" }
#     alias: "grouped"
#
#   # 分组子 pipeline（write 路径支持 {column} 模板）
#   - operation: "group_apply"
#     input: "src"
#     group_columns: ["category"]
#     pipeline:
#       - operation: "sort"
#         by: [{ column: "amount", order: "desc" }]
#         limit: 3
#       - operation: "write"
#         target: { type: "csv", path: "output/group_{category}.csv" }
#     alias: "top"
#
#   # 表连接
#   - operation: "join"
#     how: "left"
#     on: ["category"]
#     right: { dataset: "lookup" }
#
#   # 跨目录合并（collect）→ 去重 → 按文件名输出
#   # datasets:
#   #   dir_a:
#   #     type: "csv"
#   #     path: "/data/dir_a/*.csv.zst"
#   #     compression: "zstd"
#   #     has_header: true
#   #     align_columns: true
#   #   dir_b:
#   #     type: "csv"
#   #     path: "/data/dir_b/*.csv.zst"
#   #     compression: "zstd"
#   #     has_header: true
#   #     align_columns: true
#   #
#   # - operation: "collect"
#   #   directories: ["dir_a", "dir_b"]
#   #   alias: "merged"
#   # - operation: "dedup"
#   #   input: "merged"
#   #   subset: ["id"]
#   #   keep: "first"
#   # - operation: "group_apply"
#   #   input: "deduped"
#   #   group_columns: ["_source_file"]
#   #   pipeline:
#   #     - operation: "write"
#   #       target: { type: "csv", path: "output/{_source_file}" }
#
#   # 计算列
#   - operation: "with_columns"
#     expressions:
#       - { alias: "total", expr: "price * quantity" }
#
#   # 列变换
#   - operation: "transform"
#     transforms:
#       - { column: "name", action: "uppercase" }
#
#   # 远程读取（需先配置 remote）
#   # - operation: "read"
#   #   source:
#   #     type: "csv"
#   #     remote: "myserver"
#   #     remote_path: "/data/input.csv"
#   #   alias: "remote"
#
#   # MySQL 读取（需先配置 remote）
#   # elephant remote add mydb --type mysql --host localhost --port 3306 --user root --path mydb
#   # - operation: "read"
#   #   source:
#   #     type: "mysql"
#   #     remote: "mydb"
#   #     path: "users"                   # 表名 → SELECT * FROM users
#   #   alias: "mysql_data"

# ── 可选：执行配置 ──
# execution:
#   mode: "lazy"                       # lazy | eager | streaming
#   temp_dir: "/ssd/tmp"               # 大数据集 spill-to-disk 目录
#   low_memory: false
#   n_threads: 4
#   read_chunk_size: 50000
#   use_temp_files: false              # 每步写临时文件减少内存

# ── 查看完整文档: elephant help
"##;

#[derive(Parser)]
#[command(name = "elephant")]
#[command(version = "0.7.0")]
#[command(about = "YAML 驱动的 CSV 数据处理流水线", long_about = None)]
#[command(disable_help_subcommand = true)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// 运行 YAML 流水线配置文件
    Run {
        /// YAML 配置文件路径
        #[arg(value_name = "YAML_FILE")]
        yaml_file: PathBuf,

        /// 仅解析配置不执行任务
        #[arg(long, help = "仅解析配置，验证合法性并打印步骤概览，不实际执行")]
        dry_run: bool,

        /// 执行模式（覆盖 YAML 中的 execution.mode）
        #[arg(long, value_name = "MODE", help = "执行模式: lazy | eager | streaming")]
        mode: Option<String>,

        /// 日志级别（覆盖 YAML 中的 execution.log_level）
        #[arg(long, value_name = "LEVEL", help = "日志级别: debug | info | warn | error")]
        log_level: Option<String>,

        /// 日志文件路径（覆盖 YAML 中的 execution.log_file）
        #[arg(long, value_name = "PATH", help = "日志文件路径")]
        log_file: Option<String>,

        /// 断点续跑：跳过已完成步骤
        #[arg(long, help = "断点续跑模式，跳过上次已完成的步骤")]
        resume: bool,

        /// 禁用进度条
        #[arg(long, help = "禁用可视化进度条")]
        no_progress: bool,
    },
    /// 创建基础样例 YAML 配置文件
    Create {
        /// 输出文件路径
        #[arg(short, long, default_value = "pipeline.yaml")]
        output: PathBuf,
    },
    /// 显示 YAML 配置参考文档（编译内置，无需外部文件）
    Help,
    /// 管理 SFTP/FTP/MySQL 远程连接
    #[command(subcommand)]
    Remote(RemoteCommands),
}

#[derive(Subcommand)]
enum RemoteCommands {
    /// 添加远程连接
    Add {
        name: String,
        #[arg(long = "type", default_value = "sftp")]
        remote_type: String,
        #[arg(long)]
        host: Option<String>,
        #[arg(long)]
        port: Option<u16>,
        #[arg(long)]
        user: Option<String>,
        #[arg(long)]
        password: Option<String>,
        #[arg(long)]
        path: Option<String>,
        #[arg(long)]
        desc: Option<String>,
        /// 连接超时（秒），默认 30
        #[arg(long = "connect-timeout")]
        connect_timeout: Option<u64>,
        /// 读写超时（秒），默认 60
        #[arg(long = "read-timeout")]
        read_timeout: Option<u64>,
        /// 最大重试次数，默认 3
        #[arg(long = "max-retries")]
        max_retries: Option<u32>,
        /// 重试间隔（秒），默认 2
        #[arg(long = "retry-delay")]
        retry_delay: Option<u64>,
        /// 开启容错模式（连接失败时返回空结果而非中止）
        #[arg(long = "fault-tolerant")]
        fault_tolerant: bool,
    },
    /// 列出所有远程连接
    List,
    /// 显示远程连接详情
    Show {
        name: String,
    },
    /// 删除远程连接
    Remove {
        name: String,
    },
    /// 测试远程连接可用性
    Ping {
        name: String,
    },
    /// 导出远程连接配置
    Export {
        /// 输出文件路径（不指定则输出到 stdout）
        #[arg(short, long)]
        output: Option<String>,
        /// 要导出的连接名称（逗号分隔，不指定则导出全部）
        #[arg(short, long, value_delimiter = ',')]
        names: Option<Vec<String>>,
    },
    /// 导入远程连接配置
    Import {
        /// 导入文件路径
        file: String,
        /// 跳过覆盖确认
        #[arg(long)]
        force: bool,
    },
}

use elephant_core::CliRunArgs;

fn main() {
    let cli = Cli::parse();

    match cli.command {
        Commands::Run {
            yaml_file,
            dry_run,
            mode,
            log_level,
            log_file,
            resume,
            no_progress,
        } => {
            let cli_args = CliRunArgs {
                dry_run,
                mode,
                log_level,
                log_file,
                resume,
                no_progress,
            };
            match executor::run_pipeline(&yaml_file, &cli_args) {
                Ok(()) => {
                    eprintln!("✓ 成功完成");
                }
                Err(e) => {
                    eprintln!("✗ 执行失败: {e}");
                    if let Some(src) = std::error::Error::source(&e) {
                        eprintln!("  原因: {src}");
                    }
                    std::process::exit(1);
                }
            }
        }
        Commands::Create { output } => {
            match std::fs::File::create(&output) {
                Ok(mut f) => {
                    if let Err(e) = f.write_all(SAMPLE_YAML.as_bytes()) {
                        eprintln!("✗ 写入失败: {e}");
                        std::process::exit(1);
                    }
                    eprintln!("✓ 样例配置已创建: {}", output.display());
                    eprintln!("  编辑文件后运行: elephant run {}", output.display());
                }
                Err(e) => {
                    eprintln!("✗ 创建文件失败: {e}");
                    std::process::exit(1);
                }
            }
        }
        Commands::Help => {
            println!("{YAML_REFERENCE}");
        }
        Commands::Remote(sub) => match sub {
            RemoteCommands::Add {
                name,
                remote_type,
                host,
                port,
                user,
                password,
                path,
                desc,
                connect_timeout,
                read_timeout,
                max_retries,
                retry_delay,
                fault_tolerant,
            } => remote::handle_add(
                &name,
                &remote_type,
                host.as_deref(),
                port,
                user.as_deref(),
                password.as_deref(),
                path.as_deref(),
                desc.as_deref(),
                connect_timeout,
                read_timeout,
                max_retries,
                retry_delay,
                fault_tolerant,
            ),
            RemoteCommands::List => remote::handle_list(),
            RemoteCommands::Show { name } => remote::handle_show(&name),
            RemoteCommands::Remove { name } => remote::handle_remove(&name),
            RemoteCommands::Ping { name } => remote::handle_ping(&name),
            RemoteCommands::Export { output, names } => {
                remote::handle_export(output.as_deref(), names.as_deref())
            }
            RemoteCommands::Import { file, force } => remote::handle_import(&file, force),
        },
    }
}
