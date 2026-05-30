//! 文件收集、Schema 推断与预扫描分片估算。

use std::fs;
use std::io::BufRead;
use std::path::PathBuf;
use std::sync::Arc;

use arrow::array::RecordBatchReader;
use arrow::datatypes::Schema;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use elephant_common::error::PipelineError;
use elephant_config::config::Step;
use elephant_context::ExecutionContext;

pub(crate) fn gather_files(step: &Step, ctx: &dyn ExecutionContext) -> Result<Vec<PathBuf>, PipelineError> {
    let mut files: Vec<PathBuf> = Vec::new();

    if let Some(ref dirs) = step.directories {
        for dir_name in dirs {
            if let Some(fs) = ctx.get_file_set(dir_name) {
                files.extend(fs.files().iter().cloned());
            }
        }
    }

    if files.is_empty() {
        let input_name = step.input.as_deref().unwrap_or("");
        if let Some(fs) = ctx.get_file_set(input_name) {
            files = fs.files().to_vec();
        }
    }

    files.retain(|f| f.exists());
    files.sort();
    Ok(files)
}

pub(crate) fn infer_schema(files: &[PathBuf]) -> Result<Arc<Schema>, PipelineError> {
    for f in files {
        let path_str = f.to_string_lossy();
        if path_str.ends_with(".parquet") {
            let file = fs::File::open(f)?;
            let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
            return Ok(reader.schema().clone());
        }
    }
    for f in files {
        let file = fs::File::open(f)?;
        let mut buf = std::io::BufReader::new(file);
        let mut line = String::new();
        let _ = buf.read_line(&mut line);
        if !line.trim().is_empty() {
            let delimiter = b',';
            let fields: Vec<_> = line.trim().split(delimiter as char)
                .filter(|s| !s.is_empty())
                .map(|s| arrow::datatypes::Field::new(s, arrow::datatypes::DataType::Utf8, true))
                .collect();
            return Ok(Arc::new(Schema::new(fields)));
        }
    }
    Ok(Arc::new(Schema::empty()))
}

/// 快速统计所有输入文件的总行数（Parquet 读 metadata，CSV 估算）。
pub(crate) fn count_total_rows(files: &[PathBuf]) -> Result<usize, PipelineError> {
    let mut total = 0usize;
    for f in files {
        let path_str = f.to_string_lossy();
        if path_str.ends_with(".parquet") {
            let file = fs::File::open(f)?;
            let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
            total += builder.metadata().file_metadata().num_rows() as usize;
        } else {
            let size = fs::metadata(f)?.len();
            let est_row_bytes = 200u64;
            total += ((size / est_row_bytes).max(1)) as usize;
        }
    }
    Ok(total.max(1))
}

/// 根据总行数和 shard_size_mb 计算分片数，硬封顶 256 避免线程爆炸。
pub(crate) fn compute_n_shards(total_rows: usize, max_bytes: usize) -> usize {
    let est_row_bytes = 256usize;
    let total_est_bytes = total_rows.saturating_mul(est_row_bytes);
    let n = (total_est_bytes / max_bytes.max(1)).max(1);
    n.min(256)
}
