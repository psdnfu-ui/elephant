//! 断点续跑 checkpoint — 基于流水线内容 SHA256 哈希。
//!
//! 检查点文件: `.workspace/<pipeline_sha256>.json`
//! - 流水线内容不变 → 同一哈希 → 可恢复
//! - 流水线内容变更 → 新哈希 → 从头执行

use std::path::{Path, PathBuf};

use sha2::Digest;
use serde::{Serialize, Deserialize};

use elephant_common::error::PipelineError;

const SCHEMA_VERSION: u32 = 1;

/// 单个已完成步骤的记录。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CompletedStep {
    /// 步骤索引（0-based）。
    pub index: usize,
    /// 操作名称。
    pub operation: String,
    /// 步骤 ID（可选）。
    pub step_id: Option<String>,
    /// 输出别名。
    pub alias: String,
    /// 步骤耗时（毫秒）。
    pub elapsed_ms: u64,
    /// 输出行数。
    pub row_count: usize,
}

/// 检查点：记录流水线执行进度。
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Checkpoint {
    pub schema_version: u32,
    /// 流水线 YAML 内容的 SHA256。
    pub pipeline_sha256: String,
    /// 已完成步骤列表。
    pub completed_steps: Vec<CompletedStep>,
    /// 最后更新时间（ISO 8601）。
    pub last_updated: String,
}

impl Checkpoint {
    pub fn new(pipeline_sha256: &str) -> Self {
        Self {
            schema_version: SCHEMA_VERSION,
            pipeline_sha256: pipeline_sha256.to_string(),
            completed_steps: Vec::new(),
            last_updated: chrono_now(),
        }
    }

    /// 最后完成的步骤索引，无则为 None。
    pub fn last_completed_index(&self) -> Option<usize> {
        self.completed_steps.last().map(|s| s.index)
    }

    /// 记录一个步骤完成。
    pub fn record_step(&mut self, step: CompletedStep) {
        // 去重：相同 index 的步骤只保留最新
        self.completed_steps.retain(|s| s.index != step.index);
        self.completed_steps.push(step);
        self.completed_steps.sort_by_key(|s| s.index);
        self.last_updated = chrono_now();
    }
}

/// 计算流水线 YAML 内容的 SHA256。
pub fn pipeline_sha256(yaml_content: &str) -> String {
    let hash = sha2::Sha256::digest(yaml_content.as_bytes());
    format!("{hash:x}")
}

/// 获取检查点文件路径。
pub fn checkpoint_path(workspace: &Path, sha256: &str) -> PathBuf {
    workspace.join(format!("{sha256}.json"))
}

/// 加载检查点。
pub fn load_checkpoint(path: &Path) -> Option<Checkpoint> {
    let content = std::fs::read_to_string(path).ok()?;
    serde_json::from_str(&content).ok()
}

/// 保存检查点。
pub fn save_checkpoint(path: &Path, cp: &Checkpoint) -> Result<(), PipelineError> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(cp)
        .map_err(|e| PipelineError::Config(format!("checkpoint 序列化失败: {e}")))?;
    std::fs::write(path, json)?;
    Ok(())
}

fn chrono_now() -> String {
    // 简单 ISO 8601 时间戳，避免引入 chrono 依赖
    use std::time::SystemTime;
    let dur = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default();
    let secs = dur.as_secs();
    // 粗略 ISO 格式: YYYY-MM-DDTHH:MM:SS
    let days = secs / 86400;
    let time_of_day = secs % 86400;
    let hours = time_of_day / 3600;
    let mins = (time_of_day % 3600) / 60;
    let secs_rem = time_of_day % 60;
    // 简化：从 1970-01-01 计算
    let (y, m, d) = days_to_ymd(days as i64);
    format!("{y:04}-{m:02}-{d:02}T{hours:02}:{mins:02}:{secs_rem:02}")
}

fn days_to_ymd(total_days: i64) -> (i64, u32, u32) {
    // 从 1970-01-01 起算的粗略日期
    let mut days = total_days;
    let mut year = 1970i64;
    loop {
        let days_in_year = if is_leap(year) { 366 } else { 365 };
        if days < days_in_year { break; }
        days -= days_in_year;
        year += 1;
    }
    let month_days = if is_leap(year) {
        [31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
    } else {
        [31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
    };
    let mut month = 1u32;
    for &md in &month_days {
        let md = md as i64;
        if days < md { break; }
        days -= md;
        month += 1;
    }
    (year, month, (days + 1) as u32)
}

fn is_leap(y: i64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || y % 400 == 0
}
