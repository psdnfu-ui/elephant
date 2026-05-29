//! 哈希分片（Arrow 版本，简化存根）。

use elephant_common::error::PipelineError;
use elephant_common::FileSet;

pub fn compute_shard_count(total_bytes: u64, _n_threads: usize, shard_size_mb: Option<usize>) -> usize {
    if total_bytes == 0 { return 1; }
    let mb = total_bytes / (1024 * 1024);
    let target_mb = shard_size_mb.unwrap_or(16).max(1) as u64;
    mb.div_ceil(target_mb).clamp(1, 1024) as usize
}

pub fn hash_shard_csv(
    _path: &std::path::Path,
    _keys: Option<&[String]>,
    _n_shards: usize,
    _temp_dir: &std::path::Path,
) -> Result<FileSet, PipelineError> {
    Ok(FileSet::empty())
}
