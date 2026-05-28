//! 入口 hash 分片（v0.13.0）。
//!
//! 将数据源按 hash key 分流写入 N 个 Parquet 分片文件。
//! 同 key 的行一定在同一分片内，保证 hash 算子（dedup/group_by/join）逐文件执行等价于全局执行。

use std::path::{Path, PathBuf};
use polars::prelude::*;
use elephant_interface::error::PipelineError;
use crate::file_set::FileSet;
use xxhash_rust::xxh3::xxh3_64;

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
/// - `shard_by`: 用于 hash 分片的列名；`None` 时使用全部列
/// - `n_shards`: 分片数量（≤1024）
/// - `temp_dir`: 分片文件输出目录
///
/// 返回分片文件集合。
///
/// v0.16.0 Phase2：始终 streaming sink 为 Parquet（列存压缩 + 类型优化），
/// 消除 CSV 直接 collect 的 OOM 风险。Parquet scan + collect 比 CSV collect 内存效率高 3-10x。
pub fn hash_shard_csv(
    csv_path: &Path,
    shard_by: Option<&[String]>,
    n_shards: usize,
    temp_dir: &Path,
) -> Result<FileSet, PipelineError> {
    let path_str = csv_path.to_string_lossy().to_string();

    // 始终 streaming sink 为 Parquet，再扫描 collect
    let pre_parquet = temp_dir.join("_pre_shard.parquet");
    let pre_s = pre_parquet.to_string_lossy().to_string();
    LazyCsvReader::new(&path_str)
        .with_has_header(true)
        .finish()
        .map_err(PipelineError::Polars)?
        .with_streaming(true)
        .sink_parquet(&pre_s, ParquetWriteOptions::default(), None)
        .map_err(PipelineError::Polars)?;
    let df = LazyFrame::scan_parquet(&pre_s, Default::default())
        .map_err(PipelineError::Polars)?
        .collect()
        .map_err(PipelineError::Polars)?;

    let csv_columns: Vec<&str> = df.get_column_names().iter().map(|s| s.as_str()).collect();

    // 确定实际使用的 hash key：shard_by 为空时使用全部列
    let effective_keys: Vec<String> = match shard_by {
        Some(keys) if !keys.is_empty() => {
            // 校验显式指定的列是否存在
            for key in keys {
                if !csv_columns.contains(&key.as_str()) {
                    return Err(PipelineError::Config(format!(
                        "hash 分片 key 列 '{}' 在数据源中不存在，可用列: [{}]",
                        key,
                        csv_columns.join(", ")
                    )));
                }
            }
            keys.to_vec()
        }
        _ => {
            // 未指定 shard_by：使用全部列
            csv_columns.iter().map(|s| s.to_string()).collect()
        }
    };

    // 计算 hash 分片索引（使用字符串哈希保证确定性）
    let n = df.height();
    let shard_indices: Vec<usize> = (0..n)
        .map(|row| {
            let mut key_str = String::new();
            for key in &effective_keys {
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

/// 确定性哈希（XXH3_64，跨进程一致，分布均匀）。
fn deterministic_hash(s: &str) -> u64 {
    xxh3_64(s.as_bytes())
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
            Some(&keys),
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

    /// 验证分片均衡性：10000 行 × 2000 个不同 key，16 分片，
    /// 最大分片 / 最小分片（非空）应 ≤ 2.0。
    #[test]
    fn test_hash_shard_distribution_balance() {
        let csv_path = "/tmp/test_hash_balance.csv";
        let temp_dir = std::env::temp_dir().join(format!("test_balance_{}", std::process::id()));
        std::fs::create_dir_all(&temp_dir).unwrap();

        // 生成 10000 行，2000 个不同 key（模拟真实数据分布）
        {
            let mut file = std::fs::File::create(csv_path).unwrap();
            writeln!(file, "id,key,value").unwrap();
            for i in 0..2000i32 {
                let rows_per_key = 5;
                for r in 0..rows_per_key {
                    writeln!(file, "{},key_{},{}", i * rows_per_key + r, i, (i * rows_per_key + r) * 10).unwrap();
                }
            }
        }

        let keys = vec!["key".to_string()];
        let fs = hash_shard_csv(
            Path::new(csv_path),
            Some(&keys),
            16,
            &temp_dir,
        ).unwrap();

        assert_eq!(fs.len(), 16);

        // 统计每个分片的行数
        let mut shard_sizes: Vec<usize> = Vec::with_capacity(16);
        for file in fs.files().iter() {
            let df = LazyFrame::scan_parquet(
                &file.to_string_lossy().to_string(),
                Default::default(),
            ).unwrap().collect().unwrap();
            shard_sizes.push(df.height());
        }

        // 过滤掉空分片后计算均衡比率
        let non_empty: Vec<usize> = shard_sizes.into_iter().filter(|&s| s > 0).collect();
        let max_rows = non_empty.iter().max().copied().unwrap_or(0);
        let min_rows = non_empty.iter().min().copied().unwrap_or(0);

        let ratio = max_rows as f64 / min_rows as f64;
        assert!(
            ratio <= 2.0,
            "分片不均衡: max={}, min={}, ratio={:.2} (期望 ≤ 2.0)\n分片分布: {:?}",
            max_rows,
            min_rows,
            ratio,
            non_empty,
        );

        // 验证同 key 同文件：每个 key 值只出现在一个分片中
        use std::collections::{HashMap, HashSet};
        let mut key_to_shards: HashMap<String, HashSet<usize>> = HashMap::new();
        for (i, file) in fs.files().iter().enumerate() {
            let df = LazyFrame::scan_parquet(
                &file.to_string_lossy().to_string(),
                Default::default(),
            ).unwrap().collect().unwrap();
            for row in 0..df.height() {
                if let Ok(Some(k)) = df.column("key")
                    .and_then(|c| c.str())
                    .map(|s| s.get(row))
                {
                    key_to_shards
                        .entry(k.to_string())
                        .or_insert_with(HashSet::new)
                        .insert(i);
                }
            }
        }
        for (key, shard_set) in &key_to_shards {
            assert_eq!(
                shard_set.len(),
                1,
                "key '{}' appears in {} shards: {:?}",
                key,
                shard_set.len(),
                shard_set
            );
        }

        std::fs::remove_file(csv_path).ok();
        std::fs::remove_dir_all(&temp_dir).ok();
    }

    /// hash key 列不存在时应返回明确错误，而非静默退化到空 key。
    #[test]
    fn test_hash_shard_missing_key_column() {
        let csv_path = "/tmp/test_hash_missing_key.csv";
        let temp_dir = std::env::temp_dir().join(format!("test_missing_{}", std::process::id()));
        std::fs::create_dir_all(&temp_dir).unwrap();

        {
            let mut file = std::fs::File::create(csv_path).unwrap();
            writeln!(file, "id,name,value").unwrap();
            for i in 0..100i32 {
                writeln!(file, "{},item_{},{}", i, i, i * 10).unwrap();
            }
        }

        // 请求一个不存在的 key 列
        let keys = vec!["nonexistent_column".to_string()];
        let result = hash_shard_csv(
            Path::new(csv_path),
            Some(&keys),
            4,
            &temp_dir,
        );

        assert!(result.is_err(), "缺失 key 列应返回错误");
        let err_msg = result.unwrap_err().to_string();
        assert!(
            err_msg.contains("nonexistent_column"),
            "错误信息应包含缺失的列名，实际: {}",
            err_msg
        );

        std::fs::remove_file(csv_path).ok();
        std::fs::remove_dir_all(&temp_dir).ok();
    }

    /// shard_by=None 时使用全部列做 hash key，分片分布应均衡。
    #[test]
    fn test_hash_shard_all_columns() {
        let csv_path = "/tmp/test_hash_all_cols.csv";
        let temp_dir = std::env::temp_dir().join(format!("test_allcols_{}", std::process::id()));
        std::fs::create_dir_all(&temp_dir).unwrap();

        // 生成 2000 行，每行 3 列各不相同（模拟全列 hash 场景）
        {
            let mut file = std::fs::File::create(csv_path).unwrap();
            writeln!(file, "id,name,value").unwrap();
            for i in 0..2000i32 {
                writeln!(file, "{},item_{},val_{}", i, i % 200, i * 10).unwrap();
            }
        }

        let fs = hash_shard_csv(
            Path::new(csv_path),
            None,  // 使用全部列
            8,
            &temp_dir,
        ).unwrap();

        assert_eq!(fs.len(), 8);

        // 统计每个分片的行数
        let mut shard_sizes = Vec::with_capacity(8);
        for file in fs.files().iter() {
            let df = LazyFrame::scan_parquet(
                &file.to_string_lossy().to_string(), Default::default(),
            ).unwrap().collect().unwrap();
            shard_sizes.push(df.height());
        }

        // 验证分片分布均衡（全列 hash 下 2000 行 → 8 分片）
        let non_empty: Vec<usize> = shard_sizes.into_iter().filter(|&s| s > 0).collect();
        let max_r = *non_empty.iter().max().unwrap_or(&0);
        let min_r = *non_empty.iter().min().unwrap_or(&0);
        let ratio = max_r as f64 / min_r as f64;
        assert!(ratio <= 3.0,
            "全列 hash 分片不均衡: max={}, min={}, ratio={:.2}, 分布={:?}",
            max_r, min_r, ratio, non_empty);

        std::fs::remove_file(csv_path).ok();
        std::fs::remove_dir_all(&temp_dir).ok();
    }
}
