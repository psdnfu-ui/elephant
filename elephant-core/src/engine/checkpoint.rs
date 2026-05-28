//! Checkpoint 管理：断点续跑的状态持久化。
//!
//! split from executor.rs (v0.15.1)

use sha2::{Digest, Sha256};
use std::io::Write;
use std::path::{Path, PathBuf};

use elephant_interface::error::PipelineError;

/// Checkpoint 文件结构。
#[derive(serde::Serialize, serde::Deserialize, Debug)]
pub struct Checkpoint {
    /// Schema 版本（向前兼容）。
    pub schema_version: u32,
    /// YAML 文件的 SHA256 哈希，用于检测配置变更。
    pub yaml_sha256: String,
    /// 已完成步骤的索引列表（单 pipeline 模式）。
    pub completed_steps: Vec<usize>,
    /// 已完成任务的名称列表（多任务模式）。
    pub task_completed: Vec<String>,
    /// 上次运行时间戳。
    pub last_run: String,
}

/// 计算 YAML 文件内容的 SHA256 哈希。
pub fn compute_yaml_hash(yaml_path: &Path) -> Result<String, PipelineError> {
    let content = std::fs::read_to_string(yaml_path)?;
    let mut hasher = Sha256::new();
    hasher.update(content.as_bytes());
    let hash = hasher.finalize();
    Ok(format!("{:x}", hash))
}

/// 获取 checkpoint 文件路径（与 YAML 同目录下的 .{stem}_checkpoint.json）。
pub fn checkpoint_path(yaml_path: &Path) -> PathBuf {
    let parent = yaml_path.parent().unwrap_or_else(|| Path::new("."));
    let stem = yaml_path
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("pipeline");
    parent.join(format!(".{}_checkpoint.json", stem))
}

/// 加载 checkpoint，如果 YAML 哈希匹配则返回，否则返回 None。
pub fn load_checkpoint(yaml_path: &Path) -> Option<Checkpoint> {
    let cp_path = checkpoint_path(yaml_path);
    let content = std::fs::read_to_string(&cp_path).ok()?;
    let cp: Checkpoint = serde_json::from_str(&content).ok()?;
    let current_hash = compute_yaml_hash(yaml_path).ok()?;
    if cp.yaml_sha256 == current_hash {
        Some(cp)
    } else {
        None
    }
}

/// 写入 checkpoint 文件。
pub fn save_checkpoint(yaml_path: &Path, cp: &Checkpoint) -> Result<(), PipelineError> {
    let cp_path = checkpoint_path(yaml_path);
    let content = serde_json::to_string_pretty(cp).map_err(|e| {
        PipelineError::Config(format!("序列化 checkpoint 失败: {e}"))
    })?;
    let mut file = std::fs::File::create(&cp_path)?;
    file.write_all(content.as_bytes())?;
    Ok(())
}

/// 保存任务完成 checkpoint（多任务模式）。
pub fn save_task_checkpoint(
    yaml_path: &Path,
    task_name: &str,
    checkpoint: Option<&Checkpoint>,
) -> Result<(), PipelineError> {
    let cp = match checkpoint {
        Some(cp) => cp,
        None => return Ok(()),
    };
    let mut new_cp = Checkpoint {
        schema_version: 1,
        yaml_sha256: cp.yaml_sha256.clone(),
        completed_steps: cp.completed_steps.clone(),
        task_completed: cp.task_completed.clone(),
        last_run: crate::context::chrono_now(),
    };
    if !new_cp.task_completed.contains(&task_name.to_string()) {
        new_cp.task_completed.push(task_name.to_string());
    }
    save_checkpoint(yaml_path, &new_cp)
}

/// 获取当前时间的简化字符串（UTC+8）。
#[allow(dead_code)]
fn chrono_now() -> String {
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    let secs = t.as_secs();
    let h = (secs / 3600) % 24 + 8;
    let m = (secs / 60) % 60;
    let s = secs % 60;
    format!("{:02}:{:02}:{:02}", h, m, s)
}
