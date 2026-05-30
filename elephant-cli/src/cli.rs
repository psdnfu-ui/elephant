//! CLI argument definitions.

use clap::{Parser, Subcommand};
use std::path::PathBuf;

#[derive(Parser)]
#[command(name = "elephant")]
#[command(version = "0.15.0")]
#[command(
    about = "YAML 驱动的 CSV 数据处理流水线",
    long_about = "基于 Rust + Polars 的声明式数据管道工具。支持 16 种操作，多任务编排，远程 SFTP/FTP 读写，压缩解压，断点续跑，dry-run 模拟运行。"
)]
#[command(disable_help_subcommand = true)]
pub struct Cli {
    #[command(subcommand)]
    pub command: Commands,
}

#[derive(Subcommand)]
pub enum Commands {
    /// 运行 YAML 流水线配置文件
    ///
    /// 支持 dry-run、断点续跑、多级别日志、CLI 参数覆盖等增强功能。
    Run {
        /// YAML 配置文件路径
        #[arg(value_name = "YAML_FILE")]
        yaml_file: PathBuf,

        /// 仅解析配置不执行任务
        #[arg(long, help = "仅解析配置，验证合法性并打印步骤概览，不实际执行")]
        dry_run: bool,

        /// 日志级别（覆盖 YAML 中的 execution.log_level）
        #[arg(long, value_name = "LEVEL", help = "日志级别: debug | info | warn | error")]
        log_level: Option<String>,

        /// 日志文件路径（覆盖 YAML 中的 execution.log_file）
        #[arg(long, value_name = "PATH", help = "日志文件路径")]
        log_file: Option<String>,

        /// 断点续跑：跳过已完成步骤
        #[arg(long, help = "断点续跑模式，跳过上次已完成的步骤")]
        resume: bool,

        /// 跳过预执行 WARNING 确认（CI / 自动化）
        #[arg(short = 'y', long, help = "跳过 WARNING 交互确认，直接执行")]
        yes: bool,

        /// 禁用进度条
        #[arg(long, help = "禁用可视化进度条")]
        no_progress: bool,

        /// IO 算子读取线程数（read/transform/collect，覆盖 YAML execution.read_threads）
        #[arg(long, value_name = "N", help = "read/transform/collect 读取线程数")]
        read_threads: Option<usize>,

        /// IO 算子写入线程数（read/transform/collect，覆盖 YAML execution.write_threads）
        #[arg(long, value_name = "N", help = "read/transform/collect 写入线程数")]
        write_threads: Option<usize>,
    },
    /// 创建 YAML 配置文件（支持多场景模板）
    Create {
        /// 输出文件路径
        #[arg(short, long, default_value = "pipeline.yaml")]
        output: PathBuf,

        /// 场景模板名称
        #[arg(short = 't', long, default_value = "basic", help = "场景模板: basic | remote | aggregation | cleaning | multi-task | compression | collect | full")]
        template: String,

        /// 列出所有可用模板
        #[arg(long, help = "列出所有可用场景模板")]
        list: bool,
    },
    /// 显示 YAML 配置参考文档（编译内置，无需外部文件）
    Help,
    /// 管理 SFTP/FTP 远程连接
    #[command(subcommand)]
    Remote(RemoteCommands),
}

#[derive(Subcommand)]
pub enum RemoteCommands {
    /// 添加远程连接（SFTP / FTP）
    Add {
        /// 连接名称
        name: String,
        /// 连接类型: sftp | ftp
        #[arg(long = "type", default_value = "sftp")]
        remote_type: String,
        /// 主机地址
        #[arg(long)]
        host: Option<String>,
        /// 端口号
        #[arg(long)]
        port: Option<u16>,
        /// 用户名
        #[arg(long)]
        user: Option<String>,
        /// 密码（不在终端回显）
        #[arg(long)]
        password: Option<String>,
        /// 默认路径
        #[arg(long)]
        path: Option<String>,
        /// 连接描述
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
    /// 列出所有远程连接（密码遮蔽显示）
    List,
    /// 显示远程连接详情（含加密状态、连接策略）
    Show {
        /// 连接名称
        name: String,
    },
    /// 删除远程连接
    Remove {
        /// 连接名称
        name: String,
    },
    /// 测试远程连接可用性（延迟 + 版本探测）
    Ping {
        /// 连接名称
        name: String,
    },
    /// 导出远程连接配置（密码保持加密）
    Export {
        /// 输出文件路径（不指定则输出到 stdout）
        #[arg(short, long)]
        output: Option<String>,
        /// 要导出的连接名称（逗号分隔，不指定则导出全部）
        #[arg(short, long, value_delimiter = ',')]
        names: Option<Vec<String>>,
    },
    /// 导入远程连接配置（同名覆盖确认）
    Import {
        /// 导入文件路径
        file: String,
        /// 跳过覆盖确认
        #[arg(long)]
        force: bool,
    },
}

