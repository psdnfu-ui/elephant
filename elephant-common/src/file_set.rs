//! 分片文件集合 — shard → merge 架构的核心数据结构。
//!
//! FileSet 持有 N 个 Parquet 分片文件路径和 shard_key 元数据。
//! 算子通过 par_iter 并行处理每个分片，透传 FileSet 信息。

use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use rayon::prelude::*;

use crate::error::PipelineError;

#[derive(Debug, Clone)]
pub struct FileSet {
    files: Vec<PathBuf>,     // sort_0.parquet .. sort_N.parquet
    lazy: bool,
    pub shard_key: Option<Vec<String>>,
}

impl FileSet {
    // ── 构造 ──

    pub fn new(files: Vec<PathBuf>) -> Self {
        Self { files, lazy: false, shard_key: None }
    }
    pub fn new_sharded(files: Vec<PathBuf>, shard_key: Vec<String>) -> Self {
        Self { files, lazy: false, shard_key: Some(shard_key) }
    }
    pub fn empty() -> Self {
        Self { files: Vec::new(), lazy: false, shard_key: None }
    }
    pub fn single(path: PathBuf) -> Self {
        Self { files: vec![path], lazy: false, shard_key: None }
    }

    // ── 属性 ──

    pub fn len(&self) -> usize { self.files.len() }
    pub fn is_empty(&self) -> bool { self.files.is_empty() }
    pub fn files(&self) -> &[PathBuf] { &self.files }
    pub fn is_lazy(&self) -> bool { self.lazy }
    pub fn single_file(&self) -> Option<&Path> {
        if self.files.len() == 1 { Some(&self.files[0]) } else { None }
    }

    // ── 分片读写 ──

    /// 将 RecordBatch 列表按 shard_size 写入 Parquet 分片文件。
    /// 返回 FileSet（包含所有分片路径）。
    pub fn write_shards(
        batches: &[RecordBatch],
        shard_size: usize,  // 每个分片的最大行数
        temp_dir: &Path,
        prefix: &str,
    ) -> Result<Self, PipelineError> {
        std::fs::create_dir_all(temp_dir)?;
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        if total_rows == 0 {
            return Ok(Self::empty());
        }

        let schema = batches[0].schema();
        let n_shards = (total_rows + shard_size - 1) / shard_size;
        let mut files = Vec::new();

        let mut batch_idx = 0;
        let mut batch_row = 0;

        for shard_i in 0..n_shards {
            let path = temp_dir.join(format!("{}_{:04}.parquet", prefix, shard_i));
            let file = std::fs::File::create(&path)?;
            let props = WriterProperties::builder().build();
            let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props))?;

            let mut written = 0;
            while written < shard_size && batch_idx < batches.len() {
                let batch = &batches[batch_idx];
                let remaining = shard_size - written;
                let available = batch.num_rows() - batch_row;
                let take = remaining.min(available);

                if take == available {
                    writer.write(batch)?;
                    written += available;
                    batch_idx += 1;
                    batch_row = 0;
                } else {
                    let slice = batch.slice(batch_row, take);
                    writer.write(&slice)?;
                    written += take;
                    batch_row += take;
                }
            }
            writer.close()?;
            files.push(path);
        }

        Ok(Self { files, lazy: false, shard_key: None })
    }

    /// 读取单个 Parquet 分片文件。
    pub fn read_one(path: &Path) -> Result<Vec<RecordBatch>, PipelineError> {
        let file = std::fs::File::open(path)?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
        let batches: Result<Vec<_>, _> = reader.collect();
        Ok(batches?)
    }

    /// 并行读取所有分片文件。
    pub fn par_read(&self) -> Result<Vec<RecordBatch>, PipelineError> {
        if self.files.is_empty() {
            return Ok(vec![RecordBatch::new_empty(Arc::new(
                arrow::datatypes::Schema::empty()
            ))]);
        }
        let results: Vec<Vec<RecordBatch>> = self.files
            .par_iter()
            .map(|f: &std::path::PathBuf| -> Result<Vec<RecordBatch>, PipelineError> { Self::read_one(f) })
            .collect::<Result<Vec<Vec<RecordBatch>>, PipelineError>>()?;
        Ok(results.into_iter().flatten().collect())
    }

    /// 串行读取所有分片文件。
    pub fn read_all(&self) -> Result<Vec<RecordBatch>, PipelineError> {
        let mut all = Vec::new();
        for f in &self.files {
            all.extend(Self::read_one(f)?);
        }
        Ok(all)
    }

    /// 对每个分片执行并行处理，输出新的 FileSet。
    /// `f` 对每个 RecordBatch 返回处理后的 RecordBatch。
    pub fn par_process<F>(&self, f: F) -> Result<Vec<RecordBatch>, PipelineError>
    where
        F: Fn(&RecordBatch) -> Result<RecordBatch, PipelineError> + Send + Sync,
    {
        if self.files.is_empty() {
            return Ok(vec![]);
        }
        let results: Vec<Vec<RecordBatch>> = self.files
            .par_iter()
            .map(|path: &std::path::PathBuf| -> Result<Vec<RecordBatch>, PipelineError> {
                let batches = Self::read_one(path)?;
                batches.iter().map(|b| f(b)).collect::<Result<Vec<arrow::record_batch::RecordBatch>, PipelineError>>()
            })
            .collect::<Result<Vec<Vec<RecordBatch>>, PipelineError>>()?;
        Ok(results.into_iter().flatten().collect())
    }

    /// 对每个分片执行并行处理，输出新的 FileSet。
    /// `f` 接收全部 batches，返回全部 batches。
    pub fn par_process_all<F>(&self, f: F) -> Result<Vec<RecordBatch>, PipelineError>
    where
        F: Fn(&[RecordBatch]) -> Result<Vec<RecordBatch>, PipelineError> + Send + Sync,
    {
        if self.files.is_empty() {
            return Ok(vec![]);
        }
        let results: Vec<Vec<RecordBatch>> = self.files
            .par_iter()
            .map(|path: &std::path::PathBuf| -> Result<Vec<RecordBatch>, PipelineError> {
                let batches = Self::read_one(path)?;
                f(&batches)
            })
            .collect::<Result<Vec<Vec<RecordBatch>>, PipelineError>>()?;
        Ok(results.into_iter().flatten().collect())
    }

    /// 合并两个 FileSet。
    pub fn merge(&self, other: &FileSet) -> Self {
        let mut merged = self.files.clone();
        merged.extend(other.files.clone());
        Self { files: merged, lazy: self.lazy || other.lazy, shard_key: None }
    }
}
