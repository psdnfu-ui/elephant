//! 分片文件集合（v0.13.0, v0.16.0: shard_key 元数据）。
//!
//! `FileSet` 是流水线中算子间传递的核心数据结构。
//!
//! v0.16.0 新增 `shard_key` 字段：join 算子检测双方分片键一致时可做配对 join，
//! 避免全量 hash join 的内存开销。

use std::path::{Path, PathBuf};
use polars::prelude::*;
use elephant_interface::error::PipelineError;

/// 分片文件集合。
#[derive(Debug, Clone)]
pub struct FileSet {
    files: Vec<PathBuf>,
    lazy: bool,
    /// 分片键列名（hash_shard 时设置，用于 join 预分片优化）。
    pub shard_key: Option<Vec<String>>,
}

impl FileSet {
    pub fn new(files: Vec<PathBuf>) -> Self {
        Self { files, lazy: false, shard_key: None }
    }

    /// 带分片键创建。
    pub fn new_sharded(files: Vec<PathBuf>, shard_key: Vec<String>) -> Self {
        Self { files, lazy: false, shard_key: Some(shard_key) }
    }

    pub fn lazy_marker(files: Vec<PathBuf>) -> Self {
        Self { files, lazy: true, shard_key: None }
    }

    pub fn empty() -> Self {
        Self { files: Vec::new(), lazy: false, shard_key: None }
    }

    pub fn len(&self) -> usize { self.files.len() }
    pub fn is_empty(&self) -> bool { self.files.is_empty() }
    pub fn files(&self) -> &[PathBuf] { &self.files }
    pub fn is_lazy(&self) -> bool { self.lazy }

    pub fn scan_all(&self) -> Result<Vec<LazyFrame>, PipelineError> {
        self.files.iter().map(|p| {
            LazyFrame::scan_parquet(&p.to_string_lossy().to_string(), Default::default()).map_err(PipelineError::Polars)
        }).collect()
    }

    pub fn concat_all(&self) -> Result<LazyFrame, PipelineError> {
        let lfs = self.scan_all()?;
        if lfs.is_empty() { return Ok(DataFrame::empty().lazy()); }
        if lfs.len() == 1 { return Ok(lfs.into_iter().next().unwrap()); }
        polars::prelude::concat(lfs, UnionArgs::default()).map_err(PipelineError::Polars)
    }

    pub fn single_file(&self) -> Option<&Path> {
        if self.files.len() == 1 { Some(&self.files[0]) } else { None }
    }

    pub fn merge(&self, other: &FileSet) -> Self {
        let mut merged = self.files.clone();
        merged.extend(other.files.clone());
        // 合并后分片键设为 None（不同来源不可配对）
        Self { files: merged, lazy: self.lazy || other.lazy, shard_key: None }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_file_set_empty() {
        let fs = FileSet::empty();
        assert!(fs.is_empty());
        assert_eq!(fs.len(), 0);
    }

    #[test]
    fn test_file_set_new() {
        let fs = FileSet::new(vec![PathBuf::from("/tmp/a.parquet")]);
        assert_eq!(fs.len(), 1);
        assert!(fs.shard_key.is_none());
    }

    #[test]
    fn test_sharded() {
        let fs = FileSet::new_sharded(vec![PathBuf::from("/tmp/a.parquet")], vec!["user_id".into()]);
        assert_eq!(fs.shard_key, Some(vec!["user_id".into()]));
    }
}
