//! 按 Arrow 内存预算写入 Parquet 分片。

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

use arrow::datatypes::Schema;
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

/// 按 Arrow 内存大小预算攒批并刷盘。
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
        let mut flushed = Vec::new();
        let batch_bytes: usize = batch
            .columns()
            .iter()
            .map(|c| c.get_array_memory_size())
            .sum();

        if batch_bytes > self.max_bytes {
            flushed.extend(self.flush()?);
            let path = self.next_path()?;
            write_parquet_batches(&path, &self.schema, std::slice::from_ref(&batch))?;
            flushed.push(path);
            return Ok(flushed);
        }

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
