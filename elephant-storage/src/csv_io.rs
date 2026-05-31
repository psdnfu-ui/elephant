//! CSV / Parquet 读写器实现（Arrow 版本）。

use std::fs::File;
use std::sync::Arc;

use arrow::csv::{ReaderBuilder, WriterBuilder};
use arrow::datatypes::Schema;
use arrow::record_batch::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;

use elephant_common::config::{SourceDef, TargetDef};
use elephant_common::error::PipelineError;
use crate::storage::{DataReader, DataWriter};

// ═══════════════════════════════════════════════
//  CSV Reader
// ═══════════════════════════════════════════════

pub struct CsvReader;

impl DataReader for CsvReader {
    fn read(&self, source: &SourceDef) -> Result<Vec<RecordBatch>, PipelineError> {
        let file = File::open(&source.path)?;
        let has_header = source.has_header;
        let delimiter = if source.separator.is_empty() { b',' } else { source.separator.as_bytes()[0] };

        let reader = ReaderBuilder::new(Arc::new(Schema::empty()))
            .with_header(has_header)
            .with_delimiter(delimiter)
            .build(file)?;

        let mut batches = Vec::new();
        for batch in reader {
            batches.push(batch?);
        }
        Ok(batches)
    }
}

// ═══════════════════════════════════════════════
//  CSV Writer
// ═══════════════════════════════════════════════

pub struct CsvWriter;

impl DataWriter for CsvWriter {
    fn write(&self, target: &TargetDef, batches: &[RecordBatch], _schema: &Schema) -> Result<(), PipelineError> {
        let file = File::create(&target.path)?;
        let mut writer = WriterBuilder::new().build(file);

        for batch in batches {
            writer.write(batch)?;
        }
        
        Ok(())
    }
}

// ═══════════════════════════════════════════════
//  Parquet Reader
// ═══════════════════════════════════════════════

pub struct ParquetReader;

impl DataReader for ParquetReader {
    fn read(&self, source: &SourceDef) -> Result<Vec<RecordBatch>, PipelineError> {
        let file = File::open(&source.path)?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)?
            .build()?;
        let batches: Result<Vec<_>, _> = reader.collect();
        Ok(batches?)
    }
}

// ═══════════════════════════════════════════════
//  Parquet Writer
// ═══════════════════════════════════════════════

pub struct ParquetWriter;

impl DataWriter for ParquetWriter {
    fn write(&self, target: &TargetDef, batches: &[RecordBatch], _schema: &Schema) -> Result<(), PipelineError> {
        let file = File::create(&target.path)?;
        let mut writer = ArrowWriter::try_new(file, Arc::new(_schema.clone()), None)?;

        for batch in batches {
            writer.write(batch)?;
        }

        writer.close()?;
        Ok(())
    }
}

// ═══════════════════════════════════════════════
//  Zip Reader (compressed archive)
// ═══════════════════════════════════════════════

pub struct ZipReader;

impl DataReader for ZipReader {
    fn read(&self, _source: &SourceDef) -> Result<Vec<RecordBatch>, PipelineError> {
        // ZIP reading delegates to decompress module
        Err(PipelineError::Operation("ZIP reader: use decompress first".into()))
    }

    fn supports_compression(&self) -> bool { true }
}
