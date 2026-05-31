//! YAML 流水线顶层配置与 CLI 运行参数。

use std::collections::HashMap;
use std::path::Path;

use serde::Deserialize;

use crate::error::PipelineError;

use super::{DatasetDef, ExecutionConfig, SchemaDef, Step};

/// 管道顶层配置。
#[derive(Debug, Deserialize)]
pub struct PipelineConfig {
    pub version: String,

    #[serde(default)]
    pub name: Option<String>,

    #[serde(default)]
    pub description: Option<String>,

    #[serde(default)]
    pub schemas: Option<HashMap<String, SchemaDef>>,

    #[serde(default)]
    pub datasets: Option<HashMap<String, DatasetDef>>,

    #[serde(default)]
    pub pipeline: Vec<Step>,

    #[serde(default)]
    pub tasks: Option<Vec<TaskConfig>>,

    #[serde(default)]
    pub execution: ExecutionConfig,
}

/// 多任务模式下的单个任务。
#[derive(Debug, Deserialize)]
pub struct TaskConfig {
    pub name: String,

    #[serde(default)]
    pub description: Option<String>,

    #[serde(default = "default_enable")]
    pub enable: bool,

    pub pipeline: Vec<Step>,
}

/// `elephant run` CLI 运行参数。
#[derive(Debug, Clone, Default)]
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
    pub workspace: Option<String>,
}

fn default_enable() -> bool {
    true
}

pub fn parse_config(yaml_str: &str) -> Result<PipelineConfig, PipelineError> {
    serde_yaml::from_str(yaml_str).map_err(PipelineError::Yaml)
}

pub fn parse_config_file(path: &Path) -> Result<PipelineConfig, PipelineError> {
    let content = std::fs::read_to_string(path)?;
    parse_config(&content)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_sql_step() {
        let yaml = r#"
version: "1.0"
pipeline:
  - operation: sql
    statement: |
      CREATE TEMP TABLE t OPTIONS(path='a.csv')
"#;
        let cfg = parse_config(yaml).unwrap();
        assert_eq!(cfg.pipeline.len(), 1);
        assert_eq!(cfg.pipeline[0].operation, "sql");
        assert!(cfg.pipeline[0].statement.as_ref().unwrap().contains("CREATE TEMP"));
    }
}
