//! batch 后处理：列对齐、路径元数据。

use std::path::Path;
use std::sync::Arc;

use arrow::array::{ArrayRef, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema};

use elephant_common::error::PipelineError;
use elephant_common::config::{GlobColumnsSpec, PathColumnsConfig};
use elephant_storage::glob_capture::glob_captures;

use crate::physical::operations::common::apply_columns;

use super::sources::{CompiledPathColumns, ReadContext};

pub fn align_batch(batch: &RecordBatch, target: &Arc<Schema>) -> Result<RecordBatch, PipelineError> {
    if batch.schema().as_ref() == target.as_ref() {
        return Ok(batch.clone());
    }
    let src = batch.schema();
    let mut cols: Vec<ArrayRef> = Vec::with_capacity(target.fields().len());
    for field in target.fields() {
        if let Ok(idx) = src.index_of(field.name()) {
            cols.push(batch.column(idx).clone());
        } else {
            cols.push(arrow::array::new_null_array(field.data_type(), batch.num_rows()));
        }
    }
    Ok(RecordBatch::try_new(target.clone(), cols)?)
}

#[allow(dead_code)]
pub fn apply_path_columns(
    batch: RecordBatch,
    file_path: &Path,
    cfg: &PathColumnsConfig,
) -> Result<RecordBatch, PipelineError> {
    let compiled = CompiledPathColumns::from_config(cfg)?;
    apply_path_columns_compiled(batch, file_path, &compiled)
}

pub fn apply_path_columns_compiled(
    batch: RecordBatch,
    file_path: &Path,
    cfg: &CompiledPathColumns,
) -> Result<RecordBatch, PipelineError> {
    let n = batch.num_rows();
    if n == 0 && !cfg.add_source_file && !cfg.add_source_path && cfg.extract.is_empty() {
        return Ok(batch);
    }
    let mut cols: Vec<ArrayRef> = batch.columns().to_vec();
    let mut fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();

    if cfg.add_source_file {
        let name = file_path
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("");
        cols.push(Arc::new(StringArray::from(vec![name; n.max(1)])));
        fields.push(Field::new("_source_file", DataType::Utf8, false));
    }
    if cfg.add_source_path {
        let p = file_path.to_string_lossy().to_string();
        cols.push(Arc::new(StringArray::from(vec![p; n.max(1)])));
        fields.push(Field::new("_source_path", DataType::Utf8, false));
    }
    let path_str = file_path.to_string_lossy();
    for rule in &cfg.extract {
        let val = rule
            .re
            .captures(&path_str)
            .and_then(|c| c.get(rule.group).map(|m| m.as_str().to_string()))
            .unwrap_or_default();
        cols.push(Arc::new(StringArray::from(vec![val; n.max(1)])));
        fields.push(Field::new(rule.name.as_str(), DataType::Utf8, true));
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

fn apply_glob_columns(
    batch: RecordBatch,
    file_path: &Path,
    pattern: &str,
    spec: &GlobColumnsSpec,
) -> Result<RecordBatch, PipelineError> {
    let captures = glob_captures(pattern, file_path)?;
    let n = batch.num_rows().max(1);
    let mut cols: Vec<ArrayRef> = batch.columns().to_vec();
    let mut fields: Vec<Field> = batch
        .schema()
        .fields()
        .iter()
        .map(|f| f.as_ref().clone())
        .collect();

    let append_col = |cols: &mut Vec<ArrayRef>, fields: &mut Vec<Field>, name: &str, val: &str| {
        cols.push(Arc::new(StringArray::from(vec![val; n])) as ArrayRef);
        fields.push(Field::new(name, DataType::Utf8, true));
    };

    match spec {
        GlobColumnsSpec::All => {
            for (i, val) in captures.iter().enumerate() {
                append_col(&mut cols, &mut fields, &format!("_glob_{i}"), val);
            }
        }
        GlobColumnsSpec::Sequential(names) => {
            for (i, name) in names.iter().enumerate() {
                let val = captures.get(i).map(String::as_str).unwrap_or("");
                append_col(&mut cols, &mut fields, name, val);
            }
        }
        GlobColumnsSpec::Indexed(pairs) => {
            for (idx, name) in pairs {
                let val = captures.get(*idx).map(String::as_str).unwrap_or("");
                append_col(&mut cols, &mut fields, name, val);
            }
        }
    }
    Ok(RecordBatch::try_new(Arc::new(Schema::new(fields)), cols)?)
}

pub fn process_batch(
    batch: RecordBatch,
    file_path: &Path,
    target_schema: &Arc<Schema>,
    rc: &ReadContext,
) -> Result<RecordBatch, PipelineError> {
    let mut out = if rc.align_columns {
        align_batch(&batch, target_schema)?
    } else {
        batch
    };
    if let Some(ref pc) = rc.compiled_path_columns {
        out = apply_path_columns_compiled(out, file_path, pc)?;
    }
    if let (Some(pattern), Some(spec)) = (&rc.glob_pattern, &rc.glob_columns) {
        out = apply_glob_columns(out, file_path, pattern, spec)?;
    }
    if let Some(ref cols) = rc.input_columns {
        out = apply_columns(&out, Some(cols.as_slice()))?;
    }
    Ok(out)
}
