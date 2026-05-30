//! elephant-config — YAML 配置类型定义与解析。
//!
//! 提供：
//! - PipelineConfig, Step, DatasetDef, SourceDef, TargetDef 等 YAML 类型
//! - CLI 运行参数 (CliRunArgs)
//! - YAML 解析工具函数

pub mod config;
pub mod hints;

use elephant_common::error::PipelineError;

// CLI 参数（跨 crate 共享）
#[derive(Debug, Clone)]
#[derive(Default)]
pub struct CliRunArgs {
    pub dry_run: bool,
    pub assume_yes: bool,
    pub log_level: Option<String>,
    pub log_file: Option<String>,
    pub resume: bool,
    pub no_progress: bool,
    pub shard_concurrency: Option<usize>,
    pub read_threads: Option<usize>,
    pub write_threads: Option<usize>,
    /// 覆盖 execution.workspace（测试隔离用）。
    pub workspace: Option<String>,
}


/// 从 YAML 字符串解析 PipelineConfig。
pub fn parse_config(yaml_str: &str) -> Result<config::PipelineConfig, PipelineError> {
    serde_yaml::from_str(yaml_str).map_err(PipelineError::Yaml)
}

/// 从文件解析 PipelineConfig。
pub fn parse_config_file(path: &str) -> Result<config::PipelineConfig, PipelineError> {
    let content = std::fs::read_to_string(path)?;
    parse_config(&content)
}
