//! CSV 读写器 — 实现 DataReader / DataWriter trait。
//!
//! 支持：
//! - 本地文件、glob 通配符、列对齐
//! - 压缩解压（tar/zip/zstd/gz）
//! - 远程传输（SFTP/FTP）
//! - 路径元数据提取
//! - 无表头列名支持

use elephant_interface::config::{SourceDef, TargetDef};
use elephant_interface::error::PipelineError;
use elephant_interface::storage::{DataReader, DataWriter};
use elephant_interface::types;
use polars::prelude::*;
use std::sync::Arc;

// ── CSV Reader ──

pub struct CsvReader;

impl DataReader for CsvReader {
    fn read(&self, source: &SourceDef) -> Result<DataFrame, PipelineError> {
        let path = resolve_source_path(source)?;
        let sep = source.separator.as_bytes().first().copied().unwrap_or(b',');
        let schema = build_schema(source)?;
        read_csv_eager(&path, source.has_header, sep, &schema)
    }

    fn read_lazy(&self, source: &SourceDef) -> Result<LazyFrame, PipelineError> {
        let path = resolve_source_path(source)?;
        let sep = source.separator.as_bytes().first().copied().unwrap_or(b',');
        let schema = build_schema(source)?;
        read_csv_lazy(&path, source.has_header, sep, &schema)
    }

    fn supports_glob(&self) -> bool { true }
}

// ── CSV Writer ──

pub struct CsvWriter;

impl DataWriter for CsvWriter {
    fn write_df(&self, df: &mut DataFrame, target: &TargetDef) -> Result<(), PipelineError> {
        let path = &target.path;
        ensure_parent_dir(path)?;
        let mut file = std::fs::File::create(path)?;
        let has_header = target.has_header;
        polars::prelude::CsvWriter::new(&mut file)
            .include_header(has_header)
            .finish(df)
            .map_err(PipelineError::Polars)?;
        Ok(())
    }

    fn sink_lf(&self, lf: LazyFrame, target: &TargetDef) -> Result<(), PipelineError> {
        let path = &target.path;
        ensure_parent_dir(path)?;
        let sink_opts = CsvWriterOptions {
            include_header: target.has_header,
            ..Default::default()
        };
        lf.with_streaming(true)
            .sink_csv(path, sink_opts, None)
            .map_err(|e| PipelineError::Operation(format!("sink_csv: {e}")))?;
        Ok(())
    }
}



// ── Zip Reader ──

pub struct ZipReader;

impl DataReader for ZipReader {
    fn read(&self, source: &SourceDef) -> Result<DataFrame, PipelineError> {
        let tmp = std::env::temp_dir().join(format!("elephant_zip_{}", std::process::id()));
        let files = crate::decompress::decompress_archive(
            std::path::Path::new(&source.path), &tmp, "zip"
        )?;
        let csv_files: Vec<_> = files.into_iter().filter(|f| {
            f.extension().map(|e| e == "csv").unwrap_or(false)
        }).collect();
        let mut dfs = Vec::new();
        for f in &csv_files {
            let df = CsvReader.read(&SourceDef {
                path: f.to_string_lossy().to_string(),
                ..source.clone()
            })?;
            dfs.push(df);
        }
        let mut base = dfs.remove(0);
        for df in dfs { base.vstack_mut(&df).map_err(PipelineError::Polars)?; }
        let _ = std::fs::remove_dir_all(&tmp);
        Ok(base)
    }

    fn read_lazy(&self, source: &SourceDef) -> Result<LazyFrame, PipelineError> {
        Ok(self.read(source)?.lazy())
    }

    fn supports_glob(&self) -> bool { false }
}

// ── Helpers ──

fn ensure_parent_dir(path: &str) -> Result<(), PipelineError> {
    if let Some(parent) = std::path::Path::new(path).parent() {
        std::fs::create_dir_all(parent)?;
    }
    Ok(())
}

fn resolve_source_path(source: &SourceDef) -> Result<String, PipelineError> {
    Ok(source.path.clone())
}

fn build_schema(source: &SourceDef) -> Result<Option<Arc<Schema>>, PipelineError> {
    if let Some(ref inline) = source.schema {
        Ok(Some(Arc::new(types::schema_from_map(inline)?)))
    } else {
        Ok(None)
    }
}

fn read_csv_eager(
    path: &str, has_header: bool, _sep: u8, schema: &Option<Arc<Schema>>,
) -> Result<DataFrame, PipelineError> {
    let mut opts = CsvReadOptions::default().with_has_header(has_header);
    if let Some(s) = schema { opts = opts.with_schema(Some(s.clone())); }
    opts.try_into_reader_with_file_path(Some(path.into()))
        .map_err(|e| PipelineError::Operation(format!("read csv: {e}")))?
        .finish()
        .map_err(PipelineError::Polars)
}

fn read_csv_lazy(
    path: &str, has_header: bool, sep: u8, schema: &Option<Arc<Schema>>,
) -> Result<LazyFrame, PipelineError> {
    let mut args = LazyCsvReader::new(path)
        .with_has_header(has_header)
        .with_separator(sep);
    if let Some(s) = schema { args = args.with_schema(Some(s.clone())); }
    Ok(args.finish().map_err(PipelineError::Polars)?)
}


