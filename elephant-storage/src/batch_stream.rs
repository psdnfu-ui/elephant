//! 流式 batch 读取（CSV / Parquet）。

use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::Arc;

use arrow::array::RecordBatchReader;
use arrow::csv::ReaderBuilder;
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use elephant_common::error::PipelineError;

/// CSV 流式读取选项。
#[derive(Clone, Debug)]
pub struct CsvReadOptions {
    pub has_header: bool,
    pub delimiter: u8,
    pub batch_size: usize,
}

impl Default for CsvReadOptions {
    fn default() -> Self {
        Self { has_header: true, delimiter: b',', batch_size: 50_000 }
    }
}

/// 跳过 UTF-8 BOM。
pub fn skip_bom(file: &mut File) {
    let mut bom = [0u8; 3];
    if file.read_exact(&mut bom).is_ok() && bom == [0xEF, 0xBB, 0xBF] {
        return;
    }
    let _ = file.seek(SeekFrom::Start(0));
}

/// 流式 batch 迭代器（类型擦除）。
pub struct BatchStream {
    inner: Box<dyn Iterator<Item = Result<RecordBatch, PipelineError>> + Send>,
}

impl Iterator for BatchStream {
    type Item = Result<RecordBatch, PipelineError>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next()
    }
}

/// 流式读取 CSV RecordBatch。
pub fn read_csv_batches(
    path: &Path,
    schema: Arc<Schema>,
    opts: &CsvReadOptions,
) -> Result<BatchStream, PipelineError> {
    let mut file = File::open(path)?;
    skip_bom(&mut file);
    let reader = ReaderBuilder::new(schema)
        .with_header(opts.has_header)
        .with_delimiter(opts.delimiter)
        .with_batch_size(opts.batch_size)
        .build(file)?;
    Ok(BatchStream {
        inner: Box::new(reader.map(|b| b.map_err(PipelineError::Arrow))),
    })
}

/// 流式读取 Parquet RecordBatch。
pub fn read_parquet_batches(path: &Path) -> Result<BatchStream, PipelineError> {
    let file = File::open(path)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    Ok(BatchStream {
        inner: Box::new(reader.map(|b| b.map_err(PipelineError::Arrow))),
    })
}

/// 按扩展名选择 CSV 或 Parquet 流式读取。
pub fn read_file_batches(
    path: &Path,
    schema: Arc<Schema>,
    csv_opts: &CsvReadOptions,
) -> Result<BatchStream, PipelineError> {
    if is_parquet(path) {
        read_parquet_batches(path)
    } else {
        read_csv_batches(path, schema, csv_opts)
    }
}

/// 统一流式读取入口（与 `read_file_batches` 等价）。
pub fn stream_file_batches(
    path: &Path,
    schema: Arc<Schema>,
    csv_opts: &CsvReadOptions,
) -> Result<BatchStream, PipelineError> {
    read_file_batches(path, schema, csv_opts)
}

/// 流水线分片文件（通常为 Parquet）流式读取。
pub fn stream_shard_file(path: &Path) -> Result<BatchStream, PipelineError> {
    if is_parquet(path) {
        read_parquet_batches(path)
    } else {
        let schema = Arc::new(Schema::empty());
        read_csv_batches(path, schema, &CsvReadOptions::default())
    }
}

pub fn is_parquet(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .map(|e| e.eq_ignore_ascii_case("parquet"))
        .unwrap_or(false)
}

/// 推断 Parquet schema。
pub fn infer_parquet_schema(path: &Path) -> Result<Arc<Schema>, PipelineError> {
    let file = File::open(path)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    Ok(reader.schema().clone())
}

/// Parquet 文件 row group 数量。
pub fn parquet_row_group_count(path: &Path) -> Result<usize, PipelineError> {
    let file = File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    Ok(builder.metadata().num_row_groups())
}

/// 读取指定 row groups 的 Parquet batch 流。
pub fn read_parquet_row_groups(path: &Path, groups: &[usize]) -> Result<BatchStream, PipelineError> {
    let file = File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let reader = builder.with_row_groups(groups.to_vec()).build()?;
    Ok(BatchStream {
        inner: Box::new(reader.map(|b| b.map_err(PipelineError::Arrow))),
    })
}

/// CSV 字节区间流式读取（start 含，end 不含；首段可含 header）。
pub fn read_csv_byte_range(
    path: &Path,
    schema: Arc<Schema>,
    opts: &CsvReadOptions,
    start: u64,
    end: u64,
    with_header: bool,
) -> Result<BatchStream, PipelineError> {
    let mut file = File::open(path)?;
    if start > 0 {
        file.seek(SeekFrom::Start(start))?;
    } else {
        skip_bom(&mut file);
    }
    let limited = file.take(end.saturating_sub(start));
    let reader = ReaderBuilder::new(schema)
        .with_header(with_header && start == 0)
        .with_delimiter(opts.delimiter)
        .with_batch_size(opts.batch_size)
        .build(limited)?;
    Ok(BatchStream {
        inner: Box::new(reader.map(|b| b.map_err(PipelineError::Arrow))),
    })
}

/// 将文件按字节均分并对齐到行边界，返回 (start, end) 区间。
pub fn csv_byte_ranges(path: &Path, n: usize) -> Result<Vec<(u64, u64)>, PipelineError> {
    use std::io::{BufRead, Seek};
    let size = std::fs::metadata(path)?.len();
    if n <= 1 || size == 0 {
        return Ok(vec![(0, size)]);
    }
    let mut starts = vec![0u64];
    for i in 1..n {
        let approx = size * i as u64 / n as u64;
        let mut file = File::open(path)?;
        file.seek(SeekFrom::Start(approx))?;
        let mut buf = std::io::BufReader::new(file);
        let mut line = Vec::new();
        buf.read_until(b'\n', &mut line)?;
        starts.push((approx + line.len() as u64).min(size));
    }
    starts.sort();
    starts.dedup();
    let mut ranges = Vec::new();
    for i in 0..starts.len() {
        let start = starts[i];
        let end = if i + 1 < starts.len() { starts[i + 1] } else { size };
        if start < end {
            ranges.push((start, end));
        }
    }
    if ranges.is_empty() {
        ranges.push((0, size));
    }
    Ok(ranges)
}

/// 写入 Parquet 文件。
pub fn write_parquet_file(
    path: &Path,
    schema: &Schema,
    batches: &[RecordBatch],
) -> Result<(), PipelineError> {
    use parquet::arrow::ArrowWriter;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let file = File::create(path)?;
    let mut writer = ArrowWriter::try_new(file, Arc::new(schema.clone()), None)?;
    for batch in batches {
        writer.write(batch)?;
    }
    writer.close()?;
    Ok(())
}

/// 写入 CSV 文件。
pub fn write_csv_file(path: &Path, batches: &[RecordBatch]) -> Result<(), PipelineError> {
    use arrow::csv::WriterBuilder;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let file = File::create(path)?;
    let mut writer = WriterBuilder::new().build(file);
    for batch in batches {
        writer.write(batch)?;
    }
    Ok(())
}
