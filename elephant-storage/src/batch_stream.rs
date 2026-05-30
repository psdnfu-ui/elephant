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
