//! 按 Arrow 逻辑内存预算写入 Parquet 分片。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow::array::{Array, StringArray, LargeStringArray};
use arrow::datatypes::{DataType, Schema};
use arrow::record_batch::RecordBatch;
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;

use crate::error::PipelineError;

/// ZSTD 压缩 + 1M 行组，供 read / 中间分片共用。
pub fn parquet_writer_props() -> WriterProperties {
    WriterProperties::builder()
        .set_compression(Compression::ZSTD(Default::default()))
        .set_max_row_group_size(1024 * 1024)
        .build()
}

/// 写入单个 Parquet 文件。
pub fn write_parquet_batches(
    path: &Path,
    schema: &Arc<Schema>,
    batches: &[RecordBatch],
) -> Result<(), PipelineError> {
    let file = std::fs::File::create(path)?;
    let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(parquet_writer_props()))?;
    for b in batches {
        writer.write(b)?;
    }
    writer.close()?;
    Ok(())
}

/// batch 的逻辑内存占用（按行内实际数据估算，slice 安全）。
pub fn logical_batch_bytes(batch: &RecordBatch) -> usize {
    logical_row_range_bytes(batch, 0, batch.num_rows())
}

/// batch 指定行区间的逻辑内存占用（不对 slice 调用 `get_array_memory_size`）。
pub fn logical_row_range_bytes(batch: &RecordBatch, start: usize, len: usize) -> usize {
    if len == 0 {
        return 0;
    }
    batch
        .columns()
        .iter()
        .map(|c| logical_array_row_range_bytes(c.as_ref(), start, len))
        .sum()
}

fn logical_array_row_range_bytes(array: &dyn Array, start: usize, len: usize) -> usize {
    if len == 0 {
        return 0;
    }
    let end = start + len;
    match array.data_type() {
        DataType::Utf8 => {
            let arr = array.as_any().downcast_ref::<StringArray>().unwrap();
            let data: usize = (start..end).map(|i| arr.value(i).len()).sum();
            data + (len + 1) * std::mem::size_of::<i32>()
        }
        DataType::LargeUtf8 => {
            let arr = array.as_any().downcast_ref::<LargeStringArray>().unwrap();
            let data: usize = (start..end).map(|i| arr.value(i).len()).sum();
            data + (len + 1) * std::mem::size_of::<i64>()
        }
        DataType::Boolean => len + len.div_ceil(8),
        DataType::Int8 | DataType::UInt8 => len,
        DataType::Int16 | DataType::UInt16 => len * 2,
        DataType::Int32 | DataType::UInt32 | DataType::Float32 => len * 4,
        DataType::Int64 | DataType::UInt64 | DataType::Float64 => len * 8,
        _ => {
            let total = array.len().max(1);
            array.get_array_memory_size() * len / total
        }
    }
}

/// 分片磁盘体积统计（MB）。
#[derive(Debug, Clone, Copy)]
pub struct ShardDiskStats {
    pub count: usize,
    pub min_mb: f64,
    pub max_mb: f64,
    pub avg_mb: f64,
}

impl ShardDiskStats {
    pub fn empty() -> Self {
        Self {
            count: 0,
            min_mb: 0.0,
            max_mb: 0.0,
            avg_mb: 0.0,
        }
    }
}

/// 统计分片 Parquet 文件的磁盘体积（MB）。
pub fn shard_disk_stats(paths: &[PathBuf]) -> ShardDiskStats {
    if paths.is_empty() {
        return ShardDiskStats::empty();
    }
    let sizes_mb: Vec<f64> = paths
        .iter()
        .filter_map(|p| std::fs::metadata(p).ok())
        .map(|m| m.len() as f64 / (1024.0 * 1024.0))
        .collect();
    if sizes_mb.is_empty() {
        return ShardDiskStats::empty();
    }
    let sum: f64 = sizes_mb.iter().sum();
    let min_mb = sizes_mb.iter().copied().fold(f64::INFINITY, f64::min);
    let max_mb = sizes_mb.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    ShardDiskStats {
        count: sizes_mb.len(),
        min_mb,
        max_mb,
        avg_mb: sum / sizes_mb.len() as f64,
    }
}

/// 按 Arrow 逻辑内存大小预算攒批并刷盘。
pub struct ShardWriter {
    schema: Arc<Schema>,
    max_bytes: usize,
    temp_dir: PathBuf,
    prefix: String,
    counter: Arc<AtomicUsize>,
    buf: Vec<RecordBatch>,
    buf_bytes: usize,
}

impl ShardWriter {
    pub fn new(
        schema: Arc<Schema>,
        max_bytes: usize,
        temp_dir: PathBuf,
        prefix: String,
        counter: Arc<AtomicUsize>,
    ) -> Self {
        Self {
            schema,
            max_bytes,
            temp_dir,
            prefix,
            counter,
            buf: Vec::new(),
            buf_bytes: 0,
        }
    }

    pub fn schema(&self) -> &Arc<Schema> {
        &self.schema
    }

    /// 喂入 batch，返回本次新刷出的分片路径。
    pub fn feed(&mut self, batch: RecordBatch) -> Result<Vec<PathBuf>, PipelineError> {
        let batch_bytes = logical_batch_bytes(&batch);

        if batch_bytes > self.max_bytes && batch.num_rows() > 1 {
            let mut flushed = self.flush()?;
            let mut start = 0;
            while start < batch.num_rows() {
                let remaining = batch.num_rows() - start;
                let mut lo = 1usize;
                let mut hi = remaining;
                while lo < hi {
                    let mid = lo + (hi - lo).div_ceil(2);
                    if logical_row_range_bytes(&batch, start, mid) <= self.max_bytes {
                        lo = mid;
                    } else {
                        hi = mid - 1;
                    }
                }
                let slice = batch.slice(start, lo);
                flushed.extend(self.feed_inner(slice)?);
                start += lo;
            }
            return Ok(flushed);
        }

        if batch_bytes > self.max_bytes {
            let mut flushed = self.flush()?;
            let path = self.next_path()?;
            write_parquet_batches(&path, &self.schema, std::slice::from_ref(&batch))?;
            flushed.push(path);
            return Ok(flushed);
        }

        self.feed_inner(batch)
    }

    fn feed_inner(&mut self, batch: RecordBatch) -> Result<Vec<PathBuf>, PipelineError> {
        let mut flushed = Vec::new();
        let batch_bytes = logical_batch_bytes(&batch);
        self.buf_bytes += batch_bytes;
        self.buf.push(batch);

        if self.buf_bytes >= self.max_bytes {
            flushed.extend(self.flush()?);
        }
        Ok(flushed)
    }

    /// 刷出缓冲区剩余数据。
    pub fn flush(&mut self) -> Result<Vec<PathBuf>, PipelineError> {
        if self.buf.is_empty() {
            return Ok(Vec::new());
        }
        let path = self.next_path()?;
        write_parquet_batches(&path, &self.schema, &self.buf)?;
        self.buf.clear();
        self.buf_bytes = 0;
        Ok(vec![path])
    }

    fn next_path(&self) -> Result<PathBuf, PipelineError> {
        let i = self.counter.fetch_add(1, Ordering::Relaxed);
        Ok(self.temp_dir.join(format!("{}_{:04}.parquet", self.prefix, i)))
    }
}

/// 根据 window_coefficient 估算 channel 容量。
pub fn channel_capacity(
    max_bytes: usize,
    window_coefficient: f64,
    read_chunk_size: usize,
) -> usize {
    let window_bytes = (max_bytes as f64 * window_coefficient) as usize;
    let estimated_batch_bytes = read_chunk_size.saturating_mul(64).max(1);
    (window_bytes / estimated_batch_bytes).clamp(2, 16)
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field};
    use std::sync::atomic::AtomicUsize;

    use super::*;

    fn temp_dir() -> PathBuf {
        static COUNTER: AtomicU64 = AtomicU64::new(0);
        let n = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "elephant_shard_writer_test_{}_{}",
            std::process::id(),
            n
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn large_string_batch(n_rows: usize, payload_len: usize) -> RecordBatch {
        let payload = "x".repeat(payload_len);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "data",
            DataType::Utf8,
            true,
        )]));
        let arr = StringArray::from(vec![payload.as_str(); n_rows]);
        RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap()
    }

    #[test]
    fn logical_row_range_scales_with_row_count() {
        let batch = large_string_batch(100, 1024);
        let full = logical_batch_bytes(&batch);
        let one = logical_row_range_bytes(&batch, 0, 1);
        assert!(one < full);
        assert!(logical_row_range_bytes(&batch, 0, 50) <= full);
    }

    #[test]
    fn oversized_batch_splits_into_few_shards_not_per_row() {
        let tmp = temp_dir();
        let schema = Arc::new(Schema::new(vec![Field::new(
            "data",
            DataType::Utf8,
            true,
        )]));
        let max_bytes = 64 * 1024;
        let counter = Arc::new(AtomicUsize::new(0));
        let mut writer = ShardWriter::new(
            schema,
            max_bytes,
            tmp.clone(),
            "test".into(),
            counter,
        );

        let batch = large_string_batch(100, 4096);
        let n_rows = batch.num_rows();
        assert!(logical_batch_bytes(&batch) > max_bytes);

        let mut paths = writer.feed(batch).unwrap();
        paths.extend(writer.flush().unwrap());

        assert!(
            paths.len() < n_rows,
            "must not create one shard per row, got {} shards for {} rows",
            paths.len(),
            n_rows
        );
        assert!(
            paths.len() <= 10,
            "expected at most 10 shards, got {}",
            paths.len()
        );

        for path in &paths {
            let batches = crate::FileSet::read_one(path).unwrap();
            let shard_bytes: usize = batches.iter().map(|b| logical_batch_bytes(b)).sum();
            assert!(
                shard_bytes <= max_bytes * 2,
                "shard logical bytes {} exceeds 2x budget {}",
                shard_bytes,
                max_bytes
            );
        }
    }

    #[test]
    fn shard_disk_stats_computes_min_max() {
        let tmp = temp_dir();
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
        let p1 = tmp.join("a.parquet");
        let p2 = tmp.join("b.parquet");
        write_parquet_batches(
            &p1,
            &schema,
            &[RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(vec![1_i64; 100]))],
            )
            .unwrap()],
        )
        .unwrap();
        write_parquet_batches(
            &p2,
            &schema,
            &[RecordBatch::try_new(
                schema.clone(),
                vec![Arc::new(Int64Array::from(vec![1_i64; 1000]))],
            )
            .unwrap()],
        )
        .unwrap();

        let stats = shard_disk_stats(&[p1, p2]);
        assert_eq!(stats.count, 2);
        assert!(stats.min_mb <= stats.avg_mb);
        assert!(stats.avg_mb <= stats.max_mb);
        assert!(stats.max_mb > 0.0);
    }
}
