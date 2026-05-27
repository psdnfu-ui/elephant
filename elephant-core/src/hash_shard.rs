//! 入口 hash 分片（v0.13.0）。
//!
//! 将数据源按 hash key 分流写入 N 个 Parquet 分片文件。
//! 同 key 的行一定在同一分片内，保证 hash 算子（dedup/group_by/join）逐文件执行等价于全局执行。

use std::path::{Path, PathBuf};
use polars::prelude::*;
use elephant_interface::error::PipelineError;
use crate::file_set::FileSet;

/// 智能计算分片数（v0.13.0）。
///
/// 决策因素：目标分片大小 128MB / 并行效率 / ≤1024 硬上限。
/// `total_bytes`: 输入文件总大小
/// `cpu_cores`: 可用 CPU 核心数
/// `manual_mb`: 手动指定分片大小（关闭智能分片），None 时使用智能模式
/// `shard_concurrency`: CLI 指定的并发限制，None 时不限制
pub fn compute_shard_count(
    total_bytes: u64,
    cpu_cores: usize,
    manual_mb: Option<usize>,
) -> usize {
    const DEFAULT_MB: usize = 128;
    const MIN_BYTES_FOR_SHARD: u64 = 128 * 1024 * 1024; // 128MB 不分片阈值
    const MAX_SHARDS: usize = 1024;

    if total_bytes < MIN_BYTES_FOR_SHARD {
        return 1; // 不分片
    }

    let mb = manual_mb.unwrap_or(DEFAULT_MB);
    let bytes_per_shard = (mb as u64) * 1024 * 1024;
    let n_by_size = ((total_bytes + bytes_per_shard - 1) / bytes_per_shard) as usize;
    let n = n_by_size.max(cpu_cores).min(MAX_SHARDS);
    n.max(1)
}

#[cfg(test)]
mod shard_count_tests {
    use super::*;

    #[test]
    fn test_no_shard_small_file() {
        assert_eq!(compute_shard_count(10 * 1024 * 1024, 8, None), 1);
    }

    #[test]
    fn test_shard_medium() {
        let n = compute_shard_count(500 * 1024 * 1024, 8, None);
        assert!(n >= 4 && n <= 8);
    }

    #[test]
    fn test_shard_large() {
        let n = compute_shard_count(5 * 1024 * 1024 * 1024, 16, None);
        assert!(n >= 40);
    }

    #[test]
    fn test_manual_shard_size() {
        let n = compute_shard_count(1024 * 1024 * 1024, 8, Some(256));
        assert_eq!(n, 8); // 1GB / 256MB = 4, max(cpu=8) = 8
    }
}

/// 按 hash key 将 CSV 数据分流写入 Parquet 分片文件。
///
/// - `csv_path`: 输入 CSV 路径
/// - `hash_keys`: 用于 hash 分片的列名
/// - `n_shards`: 分片数量（≤1024）
/// - `temp_dir`: 分片文件输出目录
///
/// 返回分片文件集合。
pub fn hash_shard_csv(
    csv_path: &Path,
    hash_keys: &[String],
    n_shards: usize,
    temp_dir: &Path,
) -> Result<FileSet, PipelineError> {
    let path_str = csv_path.to_string_lossy().to_string();
    let lf = LazyCsvReader::new(&path_str)
        .with_has_header(true)
        .finish()
        .map_err(PipelineError::Polars)?;

    // 收集数据（Phase 1 简单实现，后续优化为 streaming chunk）
    let df = lf.collect().map_err(PipelineError::Polars)?;

    // 计算 hash 分片索引（使用字符串哈希保证确定性）
    let n = df.height();
    let shard_indices: Vec<usize> = (0..n)
        .map(|row| {
            let mut key_str = String::new();
            for key in hash_keys {
                if let Ok(col) = df.column(key.as_str()) {
                    key_str.push_str(&format!("{:?}|", col.get(row)));
                }
            }
            let h = deterministic_hash(&key_str);
            (h as usize) % n_shards
        })
        .collect();

    // 按分片索引分组行号
    let mut shard_rows: Vec<Vec<usize>> = (0..n_shards).map(|_| Vec::new()).collect();
    for (row, &shard_idx) in shard_indices.iter().enumerate() {
        if shard_idx < n_shards {
            shard_rows[shard_idx].push(row);
        }
    }

    let mut shard_files: Vec<PathBuf> = Vec::with_capacity(n_shards);

    // 写入每个分片
    for (i, rows) in shard_rows.iter().enumerate() {
        let shard_path = temp_dir.join(format!("part_{:04}.parquet", i));
        if !rows.is_empty() {
            let idx_vals: Vec<u32> = rows.iter().map(|&r| r as u32).collect();
            let idx = UInt32Chunked::from_slice(PlSmallStr::from("_idx"), &idx_vals);
            let shard_df = df.take(&idx).map_err(PipelineError::Polars)?;

            let mut file = std::fs::File::create(&shard_path)
                .map_err(PipelineError::Io)?;
            ParquetWriter::new(&mut file)
                .finish(&mut shard_df.clone())
                .map_err(PipelineError::Polars)?;
        } else {
            // 空分片：创建空 Parquet 文件保持 schema
            let empty_df = DataFrame::empty();
            let mut file = std::fs::File::create(&shard_path)
                .map_err(PipelineError::Io)?;
            ParquetWriter::new(&mut file)
                .finish(&mut empty_df.clone())
                .map_err(PipelineError::Polars)?;
        }
        shard_files.push(shard_path);
    }

    Ok(FileSet::new(shard_files))
}

/// 确定性哈希（djb2 算法，跨进程一致）。
fn deterministic_hash(s: &str) -> u64 {
    let mut h: u64 = 5381;
    for b in s.bytes() {
        h = h.wrapping_mul(33).wrapping_add(b as u64);
    }
    h
}

/// 等宽分片：按行数均匀切分（无 hash key 的降级模式）。
pub fn equal_shard_csv(
    csv_path: &Path,
    n_shards: usize,
    temp_dir: &Path,
) -> Result<FileSet, PipelineError> {
    let path_str = csv_path.to_string_lossy().to_string();
    let lf = LazyCsvReader::new(&path_str)
        .with_has_header(true)
        .finish()
        .map_err(PipelineError::Polars)?;

    let df = lf.collect().map_err(PipelineError::Polars)?;
    let total_rows = df.height();
    let rows_per = ((total_rows as usize + n_shards - 1) / n_shards).max(1);

    let mut shard_files: Vec<PathBuf> = Vec::with_capacity(n_shards);
    for i in 0..n_shards {
        let offset = i * rows_per;
        let len = if i == n_shards - 1 {
            (total_rows as usize).saturating_sub(offset)
        } else {
            rows_per
        };
        let shard_df = df.slice(offset as i64, len);
        let shard_path = temp_dir.join(format!("part_{:04}.parquet", i));

        let mut file = std::fs::File::create(&shard_path)
            .map_err(PipelineError::Io)?;
        ParquetWriter::new(&mut file)
            .finish(&mut shard_df.clone())
            .map_err(PipelineError::Polars)?;
        shard_files.push(shard_path);
    }

    Ok(FileSet::new(shard_files))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::io::Write;

    fn make_csv(rows: usize, path: &str) {
        let mut file = fs::File::create(path).unwrap();
        writeln!(file, "id,category,value").unwrap();
        for i in 0..rows {
            writeln!(file, "{},cat_{},{}", i, i % 5, i * 10).unwrap();
        }
    }

    #[test]
    fn test_hash_shard_same_key_same_file() {
        let csv_path = "/tmp/test_hash_shard.csv";
        let temp_dir = std::env::temp_dir().join(format!("test_shard_{}", std::process::id()));
        fs::create_dir_all(&temp_dir).unwrap();
        make_csv(100, csv_path);

        let keys = vec!["category".to_string()];
        let fs = hash_shard_csv(
            Path::new(csv_path),
            &keys,
            4,
            &temp_dir,
        ).unwrap();

        assert_eq!(fs.len(), 4);
        // 验证：每个 category 值只出现在一个分片中（同 key 同文件）
        use std::collections::HashSet;
        let mut cat_to_shards: std::collections::HashMap<String, HashSet<usize>> =
            std::collections::HashMap::new();
        for (i, file) in fs.files().iter().enumerate() {
            let df = LazyFrame::scan_parquet(
                &file.to_string_lossy().to_string(),
                Default::default(),
            ).unwrap().collect().unwrap();
            for row in 0..df.height() {
                if let Ok(Some(cat)) = df.column("category")
                    .and_then(|c| c.str())
                    .map(|s| s.get(row))
                {
                    cat_to_shards
                        .entry(cat.to_string())
                        .or_insert_with(HashSet::new)
                        .insert(i);
                }
            }
        }
        for (cat, shard_set) in &cat_to_shards {
            assert_eq!(
                shard_set.len(),
                1,
                "category '{}' appears in {} shards: {:?}",
                cat,
                shard_set.len(),
                shard_set
            );
        }

        fs::remove_file(csv_path).ok();
        fs::remove_dir_all(&temp_dir).ok();
    }
}
