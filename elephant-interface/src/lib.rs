//! elephant-interface — 核心接口、配置、错误类型。
//!
//! 不包含任何实现，只定义类型和 trait。

pub mod config;
pub mod error;
pub mod types;
pub mod storage;

// CLI 参数（跨 crate 共享）
#[derive(Debug, Clone)]
pub struct CliRunArgs {
    pub dry_run: bool,
    pub log_level: Option<String>,
    pub log_file: Option<String>,
    pub resume: bool,
    pub no_progress: bool,
    pub shard_concurrency: Option<usize>,
}

impl Default for CliRunArgs {
    fn default() -> Self {
        Self {
            dry_run: false,
            log_level: None,
            log_file: None,
            resume: false,
            no_progress: false,
            shard_concurrency: None,
        }
    }
}
