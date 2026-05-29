//! 分片文件集合 — shard → merge 架构的核心数据结构。
//!
//! FileSet 持有 N 个 Parquet 分片文件路径和 shard_key 元数据。
//! 算子通过 par_iter 并行处理每个分片，透传 FileSet 信息。
//!
//! 优化:
//! - write_shards: 预计算分片边界 + 并行写 Parquet
//! - write_hash_shards: 按列 hash 分片，同 key 数据落在同一分片
//! - par_read: 并行读 + 流式收集

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::Array;
use arrow::csv::ReaderBuilder as CsvReader;
use arrow::datatypes::{DataType, Field};
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use rayon::prelude::*;

use crate::error::PipelineError;

#[derive(Debug, Clone)]
pub struct FileSet {
    files: Vec<PathBuf>,
    pub shard_key: Option<Vec<String>>,
}

impl FileSet {
    // ── 构造 ──

    pub fn new(files: Vec<PathBuf>) -> Self {
        Self { files, shard_key: None }
    }
    pub fn new_sharded(files: Vec<PathBuf>, shard_key: Vec<String>) -> Self {
        Self { files, shard_key: Some(shard_key) }
    }
    pub fn empty() -> Self {
        Self { files: Vec::new(), shard_key: None }
    }
    pub fn single(path: PathBuf) -> Self {
        Self { files: vec![path], shard_key: None }
    }

    // ── 属性 ──

    pub fn len(&self) -> usize { self.files.len() }
    pub fn is_empty(&self) -> bool { self.files.is_empty() }
    pub fn files(&self) -> &[PathBuf] { &self.files }
    pub fn single_file(&self) -> Option<&Path> {
        if self.files.len() == 1 { Some(&self.files[0]) } else { None }
    }

    // ── 读取 ──

    /// 读取单个 Parquet 分片文件（流式）。
    pub fn read_one(path: &Path) -> Result<Vec<RecordBatch>, PipelineError> {
        let file = std::fs::File::open(path)?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
        Ok(reader.collect::<Result<Vec<_>, _>>()?)
    }

    /// 并行读取所有分片文件。
    pub fn par_read(&self) -> Result<Vec<RecordBatch>, PipelineError> {
        if self.files.is_empty() {
            return Ok(vec![RecordBatch::new_empty(Arc::new(arrow::datatypes::Schema::empty()))]);
        }
        let results: Vec<Vec<RecordBatch>> = self.files
            .par_iter()
            .map(|f: &PathBuf| -> Result<Vec<RecordBatch>, PipelineError> { Self::read_one(f) })
            .collect::<Result<Vec<Vec<RecordBatch>>, PipelineError>>()?;
        Ok(results.into_iter().flatten().collect())
    }

    /// 串行读取所有分片文件。
    pub fn read_all(&self) -> Result<Vec<RecordBatch>, PipelineError> {
        if self.files.is_empty() { return Ok(vec![]); }
        let mut all = Vec::new();
        for f in &self.files { all.extend(Self::read_one(f)?); }
        Ok(all)
    }

    // ── 分片写入（优化版）──

    /// 按行数 + 字节数双约束分片，并行写入 Parquet。
    /// `max_bytes` 为硬上限：当实际 Arrow 内存超过此值时强制切分。
    pub fn write_shards(
        batches: &[RecordBatch],
        shard_size: usize,
        temp_dir: &Path,
        prefix: &str,
    ) -> Result<Self, PipelineError> {
        Self::write_shards_impl(batches, shard_size, usize::MAX, temp_dir, prefix, 0)
    }

    /// 同 `write_shards`，附加 `max_bytes` 硬上限和 `n_threads` 线程控制。
    /// `n_threads = 0` 使用全局 rayon 线程池。
    pub fn write_shards_sized(
        batches: &[RecordBatch],
        shard_size: usize,
        max_bytes: usize,
        temp_dir: &Path,
        prefix: &str,
        n_threads: usize,
    ) -> Result<Self, PipelineError> {
        Self::write_shards_impl(batches, shard_size, max_bytes, temp_dir, prefix, n_threads)
    }

    fn write_shards_impl(
        batches: &[RecordBatch],
        shard_size: usize,
        max_bytes: usize,
        temp_dir: &Path,
        prefix: &str,
        n_threads: usize,
    ) -> Result<Self, PipelineError> {
        std::fs::create_dir_all(temp_dir)?;
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        if total_rows == 0 { return Ok(Self::empty()); }

        // 按实际数据密度计算有效分片行数
        let effective_shard_size = if max_bytes < usize::MAX {
            let total_bytes: usize = batches.iter()
                .flat_map(|b| b.columns().iter())
                .map(|c| c.get_array_memory_size())
                .sum();
            let avg_bytes_per_row = if total_rows > 0 { total_bytes / total_rows.max(1) } else { 64 };
            let max_rows_by_bytes = (max_bytes / avg_bytes_per_row.max(1)).max(1);
            shard_size.min(max_rows_by_bytes)
        } else {
            shard_size
        };

        let schema = batches[0].schema();
        let n_shards = total_rows.div_ceil(effective_shard_size);

        // 预计算每个 batch 的累计行偏移
        let cumsum: Vec<usize> = batches.iter()
            .scan(0, |acc, b| { *acc += b.num_rows(); Some(*acc) })
            .collect();

        // 并行写入分片（n_threads=0 用全局池，否则用独立线程池）
        let write_shards = || -> Result<Vec<PathBuf>, PipelineError> {
            (0..n_shards)
                .into_par_iter()
                .map(|shard_i| -> Result<PathBuf, PipelineError> {
                let path = temp_dir.join(format!("{}_{:04}.parquet", prefix, shard_i));
                let file = std::fs::File::create(&path)?;
                let props = WriterProperties::builder().build();
                let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props))?;

                let start_row = shard_i * effective_shard_size;
                let end_row = ((shard_i + 1) * effective_shard_size).min(total_rows);

                // 二分查找起始 batch
                let start_b = cumsum.binary_search(&start_row).unwrap_or_else(|e| e);
                let start_off = if start_b == 0 { start_row } else { start_row - cumsum[start_b - 1] };

                let end_b = cumsum.binary_search(&end_row).unwrap_or_else(|e| e);
                let end_off = if end_b == 0 { end_row } else { end_row - cumsum[end_b - 1] };

                let mut row_pos = start_row;
                let mut bi = start_b;
                let mut ri = start_off;

                while row_pos < end_row && bi < batches.len() {
                    let batch = &batches[bi];
                    let avail = if bi == end_b { end_off - ri } else { batch.num_rows() - ri };
                    if avail == 0 { bi += 1; ri = 0; continue; }
                    let take = avail.min(end_row - row_pos);
                    let slice = if ri == 0 && take == batch.num_rows() {
                        batch.clone()
                    } else {
                        batch.slice(ri, take)
                    };
                    writer.write(&slice)?;
                    row_pos += take;
                    ri += take;
                    if ri >= batch.num_rows() { bi += 1; ri = 0; }
                }
                writer.close()?;
                Ok(path)
            })
            .collect::<Result<Vec<_>, _>>()
        };

        let paths = if n_threads > 0 {
            let pool = rayon::ThreadPoolBuilder::new()
                .num_threads(n_threads)
                .build()
                .map_err(|e| PipelineError::Config(format!("rayon 线程池创建失败: {e}")))?;
            pool.install(write_shards)?
        } else {
            write_shards()?
        };

        Ok(Self { files: paths, shard_key: None })
    }

    /// 按列 hash 分片：同 key 数据落在同一分片。
    /// - shard_cols: hash 的列名
    /// - n_shards: 分片数量
    pub fn write_hash_shards(
        batches: &[RecordBatch],
        shard_cols: &[String],
        n_shards: usize,
        temp_dir: &Path,
        prefix: &str,
    ) -> Result<Self, PipelineError> {
        std::fs::create_dir_all(temp_dir)?;
        let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
        if total_rows == 0 || n_shards == 0 { return Ok(Self::empty()); }

        let schema = batches[0].schema();
        let n = n_shards;

        // 收集每行的 hash 值 + 全局行索引
        let mut row_shards: Vec<(usize, usize)> = Vec::with_capacity(total_rows); // (global_row, shard_id)
        let mut row_off = 0;
        for batch in batches {
            for i in 0..batch.num_rows() {
                let mut hasher = DefaultHasher::new();
                for col in shard_cols {
                    if let Ok(idx) = batch.schema().index_of(col) {
                        hash_array_value(batch.column(idx).as_ref(), i, &mut hasher);
                    }
                }
                let shard_id = (hasher.finish() % (n as u64)) as usize;
                row_shards.push((row_off + i, shard_id));
            }
            row_off += batch.num_rows();
        }

        // 平坦化所有 batch 为单个大 batch
        let flat = if batches.len() == 1 { batches[0].clone() }
        else if !batches.is_empty() { arrow::compute::concat_batches(&schema, batches)? }
        else { return Ok(Self::empty()); };

        // 按 shard_id 分组行索引
        let mut shard_rows: Vec<Vec<usize>> = vec![Vec::new(); n];
        for (row, sid) in &row_shards {
            shard_rows[*sid].push(*row);
        }

        // 并行写入每个 hash 分片
        let paths: Vec<PathBuf> = (0..n)
            .into_par_iter()
            .map(|shard_i| -> Result<PathBuf, PipelineError> {
                let path = temp_dir.join(format!("{}_{:04}.parquet", prefix, shard_i));
                let file = std::fs::File::create(&path)?;
                let props = WriterProperties::builder().build();
                let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props))?;

                if !shard_rows[shard_i].is_empty() {
                    let idx_arr = arrow::array::UInt64Array::from(
                        shard_rows[shard_i].iter().map(|&r| r as u64).collect::<Vec<_>>()
                    );
                    let mut cols = Vec::with_capacity(flat.num_columns());
                    for c in 0..flat.num_columns() {
                        cols.push(arrow::compute::take(flat.column(c).as_ref(), &idx_arr, None)
                            .map_err(PipelineError::Arrow)?);
                    }
                    let shard_batch = RecordBatch::try_new(schema.clone(), cols)?;
                    writer.write(&shard_batch)?;
                }
                writer.close()?;
                Ok(path)
            })
            .collect::<Result<Vec<_>, _>>()?;

        Ok(Self { files: paths, shard_key: Some(shard_cols.to_vec()) })
    }

    // ── 并行处理 ──

    pub fn par_process<F>(&self, f: F) -> Result<Vec<RecordBatch>, PipelineError>
    where
        F: Fn(&RecordBatch) -> Result<RecordBatch, PipelineError> + Send + Sync,
    {
        if self.files.is_empty() { return Ok(vec![]); }
        let results: Vec<Vec<RecordBatch>> = self.files
            .par_iter()
            .map(|path: &PathBuf| -> Result<Vec<RecordBatch>, PipelineError> {
                let batches = Self::read_one(path)?;
                batches.iter().map(&f).collect::<Result<Vec<RecordBatch>, PipelineError>>()
            })
            .collect::<Result<Vec<Vec<RecordBatch>>, PipelineError>>()?;
        Ok(results.into_iter().flatten().collect())
    }

    pub fn par_process_all<F>(&self, f: F) -> Result<Vec<RecordBatch>, PipelineError>
    where
        F: Fn(&[RecordBatch]) -> Result<Vec<RecordBatch>, PipelineError> + Send + Sync,
    {
        if self.files.is_empty() { return Ok(vec![]); }
        let results: Vec<Vec<RecordBatch>> = self.files
            .par_iter()
            .map(|path: &PathBuf| -> Result<Vec<RecordBatch>, PipelineError> {
                let batches = Self::read_one(path)?;
                f(&batches)
            })
            .collect::<Result<Vec<Vec<RecordBatch>>, PipelineError>>()?;
        Ok(results.into_iter().flatten().collect())
    }

    /// 流式读取 CSV → 边读边写 Parquet 分片（不持有全量数据）。
    /// 内存占用 = O(shard_size), 可处理任意大文件。
    pub fn write_shards_streaming(
        csv_path: &Path,
        has_header: bool,
        delimiter: u8,
        shard_size: usize,
        temp_dir: &Path,
        prefix: &str,
    ) -> Result<Self, PipelineError> {
        use std::io::BufReader;
        std::fs::create_dir_all(temp_dir)?;

        // 推断 schema
        let mut buf = BufReader::new(std::fs::File::open(csv_path)?);
        let mut header_line = String::new();
        if has_header { let _ = std::io::BufRead::read_line(&mut buf, &mut header_line); }
        let col_names: Vec<&str> = header_line.trim().split(delimiter as char)
            .filter(|s| !s.is_empty()).collect();
        let fields: Vec<Field> = col_names.iter()
            .map(|&n| Field::new(n, DataType::Utf8, true)).collect();
        let schema = Arc::new(arrow::datatypes::Schema::new(fields));

        // 流式读取 + 流式分片写入
        let file = std::fs::File::open(csv_path)?;
        let reader = CsvReader::new(schema.clone())
            .with_header(has_header).with_delimiter(delimiter).build(file)?;

        let mut shard_i = 0usize;
        let mut current_rows = 0usize;
        let mut writer: Option<ArrowWriter<std::fs::File>> = None;
        let mut files = Vec::new();

        for batch in reader {
            let batch = batch?;
            let n = batch.num_rows();

            let mut offset = 0;
            while offset < n {
                if writer.is_none() || current_rows >= shard_size {
                    if let Some(w) = writer.take() { w.close()?; }
                    let path = temp_dir.join(format!("{}_{:04}.parquet", prefix, shard_i));
                    shard_i += 1;
                    let f = std::fs::File::create(&path)?;
                    let props = WriterProperties::builder().build();
                    writer = Some(ArrowWriter::try_new(f, schema.clone(), Some(props))?);
                    current_rows = 0;
                    files.push(path);
                }
                let take = (n - offset).min(shard_size - current_rows);
                let slice = if offset == 0 && take == n { batch.clone() } else { batch.slice(offset, take) };
                writer.as_mut().unwrap().write(&slice)?;
                current_rows += take;
                offset += take;
            }
        }
        if let Some(w) = writer { w.close()?; }

        Ok(Self { files, shard_key: None })
    }

    /// 合并两个 FileSet。
    pub fn merge(&self, other: &FileSet) -> Self {
        let mut merged = self.files.clone();
        merged.extend(other.files.clone());
        Self { files: merged, shard_key: None }
    }

    /// 删除 FileSet 中所有文件。
    pub fn cleanup_files(&self) {
        for f in &self.files {
            let _ = std::fs::remove_file(f);
        }
    }

    /// 将一组 batches 写入单个 Parquet 文件。
    pub fn write_batches_to_file(path: &Path, batches: &[RecordBatch]) -> Result<(), PipelineError> {
        if batches.is_empty() {
            let file = std::fs::File::create(path)?;
            let schema = Arc::new(arrow::datatypes::Schema::empty());
            let props = WriterProperties::builder().build();
            let writer = ArrowWriter::try_new(file, schema, Some(props))?;
            writer.close()?;
            return Ok(());
        }
        let schema = batches[0].schema();
        let file = std::fs::File::create(path)?;
        let props = WriterProperties::builder().build();
        let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
        for b in batches { writer.write(b)?; }
        writer.close()?;
        Ok(())
    }

    /// 流式并行处理：逐 shard 读 → 处理 → 立即写盘 → 释放内存。
    ///
    /// 与 `par_process` 不同，此方法不将结果累积到内存，而是直接将
    /// 每个处理后的 shard 写入独立的 Parquet 文件。
    ///
    /// - `n_threads`: 并行线程数（0 = 使用全局默认）
    /// - 返回：输出 FileSet，包含每个输入 shard 对应的输出文件
    pub fn par_process_streaming<F>(
        &self,
        f: F,
        temp_dir: &Path,
        prefix: &str,
        n_threads: usize,
    ) -> Result<FileSet, PipelineError>
    where
        F: Fn(&RecordBatch) -> Result<RecordBatch, PipelineError> + Send + Sync,
    {
        if self.files.is_empty() { return Ok(Self::empty()); }
        std::fs::create_dir_all(temp_dir)?;

        let num_threads = if n_threads > 0 { n_threads } else { rayon::current_num_threads() };
        let pool = rayon::ThreadPoolBuilder::new()
            .num_threads(num_threads)
            .build()
            .map_err(|e| PipelineError::Config(format!("rayon 线程池创建失败: {e}")))?;

        let paths: Vec<PathBuf> = pool.install(|| {
            self.files
                .par_iter()
                .enumerate()
                .map(|(i, input_path)| -> Result<PathBuf, PipelineError> {
                    let batches = Self::read_one(input_path)?;
                    let processed: Vec<RecordBatch> = batches.iter()
                        .map(&f)
                        .collect::<Result<Vec<_>, _>>()?;
                    let out_path = temp_dir.join(format!("{}_{:04}.parquet", prefix, i));
                    Self::write_batches_to_file(&out_path, &processed)?;
                    Ok(out_path)
                })
                .collect::<Result<Vec<_>, _>>()
        })?;

        Ok(Self::new(paths))
    }
}

/// Hash 单个数组值。
fn hash_array_value<H: Hasher>(arr: &dyn arrow::array::Array, idx: usize, hasher: &mut H) {
    use arrow::array::*;
    if let Some(a) = arr.as_any().downcast_ref::<Int64Array>() {
        a.value(idx).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() {
        (a.value(idx) as i64).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<StringArray>() {
        a.value(idx).hash(hasher);
    } else if let Some(a) = arr.as_any().downcast_ref::<BooleanArray>() {
        a.value(idx).hash(hasher);
    }
}
