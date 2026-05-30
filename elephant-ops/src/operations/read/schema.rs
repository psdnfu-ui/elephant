//! schema 推断与解析。

use std::collections::HashSet;
use std::fs;
use std::io::{BufRead, BufReader, Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow::array::StringArray;
use arrow::array::RecordBatchReader;
use arrow::csv::ReaderBuilder;
use arrow::datatypes::{DataType, Field, Schema};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use elephant_common::error::PipelineError;
use elephant_common::{to_utf8, types};
use elephant_config::config::SchemaDef;
use elephant_context::ExecutionContext;

use super::sources::ReadContext;

pub(crate) fn skip_bom(file: &mut fs::File) {
    let mut bom = [0u8; 3];
    if file.read_exact(&mut bom).is_ok() && bom == [0xEF, 0xBB, 0xBF] {
        return;
    }
    let _ = file.seek(SeekFrom::Start(0));
}

pub fn resolve_schema(
    rc: &ReadContext,
    ctx: &dyn ExecutionContext,
    files: &[PathBuf],
) -> Result<Arc<Schema>, PipelineError> {
    let first = files
        .first()
        .ok_or_else(|| PipelineError::Config("无输入文件".into()))?;

    if let Some(ref name) = rc.schema_ref {
        if let Some(all) = ctx.global_schemas().as_ref() {
            if let Some(def) = all.get(name) {
                let col_names = if is_parquet(first) {
                    infer_parquet_schema(first)?.fields().iter().map(|f| f.name().clone()).collect()
                } else {
                    csv_column_names(first, rc)?
                };
                return Ok(schema_from_def_ordered(def, &col_names));
            }
        }
        return Err(PipelineError::Config(format!("schema_ref '{name}' 未定义")));
    }
    if let Some(ref inline) = rc.schema_inline {
        let col_names = if is_parquet(first) {
            infer_parquet_schema(first)?.fields().iter().map(|f| f.name().clone()).collect()
        } else {
            csv_column_names(first, rc)?
        };
        return Ok(schema_from_def_ordered(inline, &col_names));
    }

    if is_parquet(first) {
        return infer_parquet_schema(first);
    }

    let col_names = if rc.align_columns && files.len() > 1 {
        union_csv_columns(files, rc)?
    } else {
        csv_column_names(first, rc)?
    };

    if rc.align_columns && files.len() > 1 {
        let fields: Vec<Field> = col_names
            .iter()
            .map(|n| Field::new(n.as_str(), DataType::Utf8, true))
            .collect();
        return Ok(Arc::new(Schema::new(fields)));
    }

    let dtypes = infer_dtypes_from_file(first, &col_names, rc)?;

    let fields: Vec<Field> = col_names
        .iter()
        .zip(dtypes.iter())
        .map(|(n, dt)| Field::new(n.as_str(), dt.clone(), true))
        .collect();
    Ok(Arc::new(Schema::new(fields)))
}

fn schema_from_def_ordered(def: &SchemaDef, col_names: &[String]) -> Arc<Schema> {
    let fields: Vec<Field> = col_names
        .iter()
        .map(|name| {
            let dt = def
                .get(name)
                .and_then(|ty| types::str_to_dtype(ty))
                .unwrap_or(DataType::Utf8);
            Field::new(name.as_str(), dt, true)
        })
        .collect();
    Arc::new(Schema::new(fields))
}

fn is_parquet(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .map(|e| e.eq_ignore_ascii_case("parquet"))
        .unwrap_or(false)
}

fn infer_parquet_schema(path: &Path) -> Result<Arc<Schema>, PipelineError> {
    let file = fs::File::open(path)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    Ok(reader.schema().clone())
}

fn csv_column_names(path: &Path, rc: &ReadContext) -> Result<Vec<String>, PipelineError> {
    let file = fs::File::open(path)?;
    let mut buf = BufReader::new(file);
    let mut header_bytes = Vec::new();
    if rc.has_header {
        let _ = buf.read_until(b'\n', &mut header_bytes);
    }
    let delim = rc.delimiter as char;
    let header_line = to_utf8(&header_bytes).unwrap_or_default();
    let col_names: Vec<String> = if !header_line.trim().is_empty() {
        header_line
            .trim()
            .split(delim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_string())
            .collect()
    } else {
        Vec::new()
    };
    if !col_names.is_empty() {
        return Ok(col_names);
    }
    if let Some(ref cn) = rc.column_names {
        return Ok(cn.clone());
    }
    let mut data_line = String::new();
    let n = if buf.read_line(&mut data_line).is_ok() && !data_line.trim().is_empty() {
        data_line.trim().split(delim).filter(|s| !s.is_empty()).count()
    } else {
        0
    };
    Ok((0..n.max(1)).map(|i| format!("col_{i}")).collect())
}

fn union_csv_columns(files: &[PathBuf], rc: &ReadContext) -> Result<Vec<String>, PipelineError> {
    let mut set: HashSet<String> = HashSet::new();
    for f in files {
        if is_parquet(f) {
            let schema = infer_parquet_schema(f)?;
            for field in schema.fields() {
                set.insert(field.name().clone());
            }
        } else {
            for name in csv_column_names(f, rc)? {
                set.insert(name);
            }
        }
    }
    let mut cols: Vec<String> = set.into_iter().collect();
    cols.sort();
    Ok(cols)
}

const SAMPLE_ROWS: usize = 1000;

fn infer_dtypes_from_file(
    path: &Path,
    col_names: &[String],
    rc: &ReadContext,
) -> Result<Vec<DataType>, PipelineError> {
    let mut samples: Vec<Vec<String>> = vec![Vec::new(); col_names.len()];
    if is_parquet(path) {
        return Ok(vec![DataType::Utf8; col_names.len()]);
    }
    let file = fs::File::open(path)?;
    let mut file = file;
    skip_bom(&mut file);
    let utf8_schema = Arc::new(Schema::new(
        col_names
            .iter()
            .map(|n| Field::new(n.as_str(), DataType::Utf8, true))
            .collect::<Vec<_>>(),
    ));
    let reader = ReaderBuilder::new(utf8_schema)
        .with_header(rc.has_header)
        .with_delimiter(rc.delimiter)
        .with_batch_size(512)
        .build(file)?;
    let mut rows = 0usize;
    for batch in reader {
        let batch = batch.map_err(PipelineError::Arrow)?;
        for col_i in 0..col_names.len() {
            if let Ok(idx) = batch.schema().index_of(&col_names[col_i]) {
                let arr = batch
                    .column(idx)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| PipelineError::Config("CSV 列类型错误".into()))?;
                for row in 0..batch.num_rows() {
                    if rows + row >= SAMPLE_ROWS {
                        break;
                    }
                    samples[col_i].push(arr.value(row).to_string());
                }
            }
        }
        rows += batch.num_rows();
        if rows >= SAMPLE_ROWS {
            break;
        }
    }
    Ok(samples
        .iter()
        .map(|s| infer_dtype_from_samples(s))
        .collect())
}

fn infer_dtype_from_samples(values: &[String]) -> DataType {
    let non_empty: Vec<&str> = values.iter().map(|s| s.as_str()).filter(|s| !s.is_empty()).collect();
    if non_empty.is_empty() {
        return DataType::Utf8;
    }
    if non_empty.iter().all(|v| {
        matches!(*v, "true" | "false" | "True" | "False" | "1" | "0")
    }) {
        return DataType::Boolean;
    }
    if non_empty.iter().all(|v| v.parse::<i64>().is_ok()) {
        return DataType::Int64;
    }
    if non_empty.iter().all(|v| v.parse::<f64>().is_ok()) {
        return DataType::Float64;
    }
    DataType::Utf8
}

/// 单文件读取 schema：align_columns 时按文件列读取，再对齐到 target。
pub fn read_schema_for_file(
    file_path: &Path,
    target: &Arc<Schema>,
    rc: &ReadContext,
    files: &[PathBuf],
) -> Result<Arc<Schema>, PipelineError> {
    if rc.align_columns && files.len() > 1 && !is_parquet(file_path) {
        let names = csv_column_names(file_path, rc)?;
        let fields: Vec<Field> = names
            .iter()
            .map(|n| Field::new(n.as_str(), DataType::Utf8, true))
            .collect();
        Ok(Arc::new(Schema::new(fields)))
    } else {
        Ok(target.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_infer_dtype() {
        assert_eq!(
            infer_dtype_from_samples(&["1".into(), "2".into(), "3".into()]),
            DataType::Int64
        );
        assert_eq!(
            infer_dtype_from_samples(&["1.5".into(), "2.0".into()]),
            DataType::Float64
        );
        assert_eq!(
            infer_dtype_from_samples(&["true".into(), "false".into()]),
            DataType::Boolean
        );
        assert_eq!(
            infer_dtype_from_samples(&["abc".into(), "1".into()]),
            DataType::Utf8
        );
    }
}
