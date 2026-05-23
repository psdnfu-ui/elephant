//! elephant — YAML 驱动的 CSV 数据处理流水线库。
//!
//! 公开模块供集成测试和外部使用。

pub mod config;

/// CLI 运行参数，从命令行传递到执行引擎。
#[derive(Debug, Clone)]
pub struct CliRunArgs {
    /// dry-run 模式：仅解析配置不执行
    pub dry_run: bool,
    /// 覆盖执行模式（lazy | eager | streaming）
    pub mode: Option<String>,
    /// 覆盖日志级别（debug | info | warn | error）
    pub log_level: Option<String>,
    /// 覆盖日志文件路径
    pub log_file: Option<String>,
    /// 断点续跑模式
    pub resume: bool,
    /// 禁用进度条
    pub no_progress: bool,
}

impl Default for CliRunArgs {
    fn default() -> Self {
        Self {
            dry_run: false,
            mode: None,
            log_level: None,
            log_file: None,
            resume: false,
            no_progress: false,
        }
    }
}
pub mod context;
pub mod crypto;
pub mod decompress;
pub mod error;
pub mod executor;
pub mod operations;
pub mod remote;
pub mod remote_io;
pub mod types;

// 公共 API 重导出
pub use executor::run_pipeline_from_str;
pub use context::{PipelineLogger, DatasetStore};
