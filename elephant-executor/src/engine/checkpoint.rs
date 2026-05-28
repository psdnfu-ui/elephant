//! 断点续跑 checkpoint（Arrow 版本，简化）。

use elephant_common::error::PipelineError;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Checkpoint {
    pub schema_version: u32,
    pub yaml_sha256: String,
    pub completed_steps: Vec<usize>,
    pub task_completed: Vec<String>,
    pub last_run: String,
}

pub fn load_checkpoint(_path: &std::path::Path) -> Option<Checkpoint> { None }
pub fn save_checkpoint(_path: &std::path::Path, _cp: &Checkpoint) -> Result<(), PipelineError> { Ok(()) }
