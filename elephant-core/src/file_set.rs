//! 分片文件集合（v0.13.0）。
//!
//! `FileSet` 是流水线中算子间传递的核心数据结构，替代 v0.12.0 的 `Dataset`。
//! 每个算子读取 FileSet 中的分片文件，处理后输出新的 FileSet。
//!
//! 特性：
//! - 惰性标记：union/collect 不物化，仅保留文件引用
//! - 遍历接口：支持顺序遍历和并行遍历（配合算子 threads）
//! - 合并读取：`scan_all()` / `concat_all()` 供 write 出口使用

use std::path::{Path, PathBuf};
use polars::prelude::*;
use elephant_interface::error::PipelineError;

/// 分片文件集合。
#[derive(Debug, Clone)]
pub struct FileSet {
    /// 分片文件路径列表（part_0000.parquet ~ part_NNNN.parquet）
    files: Vec<PathBuf>,
    /// 是否为惰性标记（union/collect 设置此标记时 files 包含多组引用）
    lazy: bool,
}

impl FileSet {
    /// 从文件列表创建。
    pub fn new(files: Vec<PathBuf>) -> Self {
        Self { files, lazy: false }
    }

    /// 创建惰性标记（不持有实际文件，仅引用）。
    pub fn lazy_marker(files: Vec<PathBuf>) -> Self {
        Self { files, lazy: true }
    }

    /// 创建空集合。
    pub fn empty() -> Self {
        Self { files: Vec::new(), lazy: false }
    }

    /// 分片文件数量。
    pub fn len(&self) -> usize {
        self.files.len()
    }

    /// 是否为空。
    pub fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    /// 文件路径列表的不可变引用。
    pub fn files(&self) -> &[PathBuf] {
        &self.files
    }

    /// 是否为惰性标记。
    pub fn is_lazy(&self) -> bool {
        self.lazy
    }

    /// 扫描所有分片文件为 LazyFrame 列表。
    pub fn scan_all(&self) -> Result<Vec<LazyFrame>, PipelineError> {
        self.files
            .iter()
            .map(|p| {
                LazyFrame::scan_parquet(
                    &p.to_string_lossy().to_string(),
                    Default::default(),
                )
                .map_err(PipelineError::Polars)
            })
            .collect()
    }

    /// 扫描并合并所有分片文件为一个 LazyFrame。
    pub fn concat_all(&self) -> Result<LazyFrame, PipelineError> {
        let lfs = self.scan_all()?;
        if lfs.is_empty() {
            return Ok(DataFrame::empty().lazy());
        }
        if lfs.len() == 1 {
            return Ok(lfs.into_iter().next().unwrap());
        }
        polars::prelude::concat(lfs, UnionArgs::default())
            .map_err(PipelineError::Polars)
    }

    /// 单文件场景：获取唯一的文件路径。
    /// 返回 None 如果文件数 ≠ 1。
    pub fn single_file(&self) -> Option<&Path> {
        if self.files.len() == 1 {
            Some(&self.files[0])
        } else {
            None
        }
    }

    /// 合并另一个 FileSet（用于 union 惰性标记）。
    pub fn merge(&self, other: &FileSet) -> Self {
        let mut merged = self.files.clone();
        merged.extend(other.files.clone());
        Self { files: merged, lazy: self.lazy || other.lazy }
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
        let files = vec![
            PathBuf::from("/tmp/part_0000.parquet"),
            PathBuf::from("/tmp/part_0001.parquet"),
        ];
        let fs = FileSet::new(files);
        assert_eq!(fs.len(), 2);
        assert!(!fs.is_lazy());
    }

    #[test]
    fn test_lazy_marker() {
        let fs = FileSet::lazy_marker(vec![PathBuf::from("/tmp/part_0000.parquet")]);
        assert!(fs.is_lazy());
    }

    #[test]
    fn test_merge() {
        let a = FileSet::new(vec![PathBuf::from("/tmp/a.parquet")]);
        let b = FileSet::new(vec![PathBuf::from("/tmp/b.parquet")]);
        let merged = a.merge(&b);
        assert_eq!(merged.len(), 2);
    }
}
