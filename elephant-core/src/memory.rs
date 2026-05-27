//! 内存预估与并发控制工具函数。
//!
//! v0.11.1: 从 shard 模块提取，供 streaming_sharder / shard / executor 共享使用。

use elephant_interface::error::PipelineError;

/// 根据 DataFrame schema 预估单行内存占用（字节）。
pub fn estimate_row_bytes(df: &polars::prelude::DataFrame) -> usize {
    use polars::prelude::DataType;
    let mut bytes: usize = 0;
    for col in df.get_columns() {
        bytes += match col.dtype() {
            DataType::String => 64,
            DataType::Int8 | DataType::UInt8 => 1,
            DataType::Int16 | DataType::UInt16 => 2,
            DataType::Int32 | DataType::UInt32 => 4,
            DataType::Int64 | DataType::UInt64 => 8,
            DataType::Float32 => 4,
            DataType::Float64 => 8,
            DataType::Categorical(_, _) | DataType::Enum(_, _) => 8,
            DataType::Date => 4,
            DataType::Datetime(_, _) => 8,
            DataType::Boolean => 1,
            _ => 16,
        };
    }
    bytes
}

/// 获取系统总内存（字节）。Linux 读 /proc/meminfo，其他平台 fallback 8GB。
pub fn get_system_memory_bytes() -> u64 {
    std::fs::read_to_string("/proc/meminfo")
        .ok()
        .and_then(|content| {
            content
                .lines()
                .find(|l| l.starts_with("MemTotal:"))
                .and_then(|line| line.split_whitespace().nth(1))
                .and_then(|kb| kb.parse::<u64>().ok())
                .map(|kb| kb * 1024)
        })
        .unwrap_or(8 * 1024 * 1024 * 1024)
}

/// 最大并行 shard 数。
pub const MAX_CONCURRENT_SHARDS: usize = 4;

/// 根据预估的单 shard 内存，计算安全的并行 shard 数。
///
/// 不超过系统总内存的 60%，上限为 MAX_CONCURRENT_SHARDS。
pub fn safe_concurrent_shards(per_shard_rows: usize, row_bytes: usize) -> usize {
    let total_mem = get_system_memory_bytes();
    let per_shard_mem = per_shard_rows as u64 * row_bytes as u64;
    if per_shard_mem == 0 {
        return MAX_CONCURRENT_SHARDS;
    }
    let max_by_mem = (total_mem * 6 / 10 / per_shard_mem) as usize;
    max_by_mem.max(1).min(MAX_CONCURRENT_SHARDS)
}

/// 内存预检：若预估所需内存超过系统 60%，返回详细错误及建议。
pub fn check_memory_for_collect(total_rows: usize, row_bytes: usize) -> Result<(), PipelineError> {
    let est_mem = total_rows as u64 * row_bytes as u64;
    let sys_mem = get_system_memory_bytes();
    if est_mem > sys_mem * 6 / 10 {
        let est_gb = est_mem as f64 / (1024.0 * 1024.0 * 1024.0);
        let sys_gb = sys_mem as f64 / (1024.0 * 1024.0 * 1024.0);
        return Err(PipelineError::Operation(format!(
            "内存不足: 预估需要 {est_gb:.1} GB 内存 ({total_rows} 行 × {row_bytes} B/行), \
             超过系统内存 {sys_gb:.1} GB 的 60%。\n\
             建议: 1) 在 YAML 中设置 execution.use_temp_files: true\n\
                   2) 设置 execution.low_memory: true\n\
                   3) 减少 execution.n_threads 降低并行度",
            est_gb = est_gb,
            total_rows = total_rows,
            row_bytes = row_bytes,
            sys_gb = sys_gb,
        )));
    }
    Ok(())
}
