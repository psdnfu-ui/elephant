//! CLI 参数定义。

use std::path::PathBuf;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "elephant")]
#[command(version = "0.15.0")]
#[command(
    about = "Spark-SQL CLI for CSV/Parquet data processing",
    long_about = "Elephant Spark-SQL — execute SQL from the command line over Arrow/Parquet pipelines."
)]
#[command(disable_help_subcommand = true)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Option<Commands>,
}

#[derive(Subcommand)]
pub enum Commands {
    /// 执行 YAML 流水线配置文件
    Run(RunArgs),
    /// 执行单条 Spark-SQL 语句
    Sql(SqlArgs),
    /// 管理工作区运行时配置（env.toml）
    #[command(subcommand)]
    Env(EnvCommands),
    /// 管理 SFTP/FTP 远程连接
    #[command(subcommand)]
    Remote(RemoteCommands),
}

#[derive(Parser)]
pub struct RunArgs {
    /// YAML 配置文件路径
    pub yaml_file: PathBuf,

    #[arg(long, help = "仅解析配置，验证合法性并打印步骤概览，不实际执行")]
    pub dry_run: bool,

    #[arg(long, value_name = "LEVEL", help = "日志级别: debug | info | warn")]
    pub log_level: Option<String>,

    #[arg(long, value_name = "PATH", help = "日志文件路径")]
    pub log_file: Option<String>,

    #[arg(long, help = "断点续跑模式，跳过上次已完成的步骤")]
    pub resume: bool,

    #[arg(short = 'y', long, help = "跳过 WARNING 交互确认，直接执行")]
    pub yes: bool,

    #[arg(long, help = "禁用可视化进度条")]
    pub no_progress: bool,

    #[arg(long, value_name = "N", help = "read/transform/collect 读取线程数")]
    pub read_threads: Option<usize>,

    #[arg(long, value_name = "N", help = "read/transform/collect 写入线程数")]
    pub write_threads: Option<usize>,

    #[arg(long, default_value = "./.workspace")]
    pub workspace: PathBuf,
}

#[derive(Parser)]
pub struct SqlArgs {
    /// SQL 语句（可与 -f / stdin 三选一）
    pub sql: Option<String>,

    #[arg(short, long, value_name = "FILE")]
    pub file: Option<PathBuf>,

    #[arg(long, default_value = "./.workspace")]
    pub workspace: PathBuf,

    #[arg(long, help = "启动交互式 SQL TUI")]
    pub tui: bool,
}

#[derive(Subcommand)]
pub enum EnvCommands {
    /// 初始化工作区默认 env.toml
    Init {
        #[arg(long, default_value = "./.workspace")]
        workspace: PathBuf,
        #[arg(long)]
        force: bool,
    },
    /// 读取配置项（无 key 则列出全部）
    Get {
        key: Option<String>,
        #[arg(long, default_value = "./.workspace")]
        workspace: PathBuf,
    },
    /// 设置配置项并持久化
    Set {
        key: String,
        value: String,
        #[arg(long, default_value = "./.workspace")]
        workspace: PathBuf,
    },
    /// 显示全部配置、默认值与说明
    Info {
        #[arg(long, default_value = "./.workspace")]
        workspace: PathBuf,
    },
}

#[derive(Subcommand)]
pub enum RemoteCommands {
    /// 添加远程连接
    Add {
        name: String,
        #[arg(long, value_name = "TYPE", default_value = "sftp")]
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
        #[arg(long, default_value_t = 30)]
        connect_timeout: u64,
        #[arg(long, default_value_t = 60)]
        read_timeout: u64,
        #[arg(long, default_value_t = 3)]
        max_retries: u32,
        #[arg(long, default_value_t = 5)]
        retry_delay: u64,
        #[arg(long)]
        fault_tolerant: bool,
    },
    List,
    Show { name: String },
    Remove { name: String },
    Ping { name: String },
    Export {
        #[arg(short, long)]
        output: Option<String>,
        #[arg(short = 'n', long)]
        names: Option<Vec<String>>,
    },
    Import {
        file: String,
        #[arg(long)]
        force: bool,
    },
}
