//! 列级批量 transform 实现。

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;

use super::compile::CompiledAction;

pub fn can_vectorize(actions: &[CompiledAction]) -> bool {
    actions.iter().all(|a| {
        matches!(
            a,
            CompiledAction::Md5
                | CompiledAction::Sha256
                | CompiledAction::Uppercase
                | CompiledAction::Lowercase
                | CompiledAction::Trim
                | CompiledAction::Replace { .. }
                | CompiledAction::Substring { .. }
        )
    })
}

pub fn apply_vectorized(
    batch: &RecordBatch,
    column: &str,
    alias: Option<&str>,
    actions: &[CompiledAction],
) -> Result<RecordBatch, PipelineError> {
    let schema = batch.schema();
    let col_idx = schema
        .index_of(column)
        .map_err(|_| PipelineError::Config(format!("列 '{column}' 不存在")))?;
    let string_arr = batch
        .column(col_idx)
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| PipelineError::Config(format!("列 '{column}' 不是字符串类型")))?;

    let mut values: Vec<Option<String>> = (0..string_arr.len())
        .map(|i| {
            if string_arr.is_null(i) {
                None
            } else {
                Some(string_arr.value(i).to_string())
            }
        })
        .collect();

    for action in actions {
        values = apply_vector_action(action, values);
    }

    let new_arr: StringArray = values.iter().map(|v| v.as_deref()).collect();
    merge_string_column(batch, column, alias, Arc::new(new_arr))
}

fn apply_vector_action(action: &CompiledAction, mut values: Vec<Option<String>>) -> Vec<Option<String>> {
    match action {
        CompiledAction::Uppercase => {
            for v in values.iter_mut() {
                if let Some(s) = v {
                    *s = s.to_uppercase();
                }
            }
        }
        CompiledAction::Lowercase => {
            for v in values.iter_mut() {
                if let Some(s) = v {
                    *s = s.to_lowercase();
                }
            }
        }
        CompiledAction::Trim => {
            for v in values.iter_mut() {
                if let Some(s) = v {
                    *s = s.trim().to_string();
                }
            }
        }
        CompiledAction::Md5 => {
            for v in values.iter_mut() {
                if let Some(s) = v {
                    let hash = md5::compute(s.as_bytes());
                    *s = format!("{hash:x}");
                }
            }
        }
        CompiledAction::Sha256 => {
            use sha2::Digest;
            for v in values.iter_mut() {
                if let Some(s) = v {
                    let hash = sha2::Sha256::digest(s.as_bytes());
                    *s = format!("{hash:x}");
                }
            }
        }
        CompiledAction::Replace { pattern, replacement } => {
            for v in values.iter_mut() {
                if let Some(s) = v {
                    *s = pattern.replace_all(s, replacement.as_str()).into_owned();
                }
            }
        }
        CompiledAction::Substring { start, end } => {
            for v in values.iter_mut() {
                if let Some(s) = v {
                    let len = s.chars().count() as isize;
                    let st = if *start < 0 { (len + start).max(0) } else { (*start).min(len) };
                    let en = match end {
                        Some(e) if *e < 0 => (len + e).max(0),
                        Some(e) => (*e).min(len),
                        None => len,
                    }
                    .max(st);
                    let st = st as usize;
                    let en = en as usize;
                    *s = s.chars().skip(st).take(en.saturating_sub(st)).collect();
                }
            }
        }
        _ => {}
    }
    values
}

fn merge_string_column(
    batch: &RecordBatch,
    column: &str,
    alias: Option<&str>,
    new_arr: ArrayRef,
) -> Result<RecordBatch, PipelineError> {
    let schema = batch.schema();
    let out_col_name = alias.unwrap_or(column);
    let new_field = Field::new(out_col_name, DataType::Utf8, true);

    let mut new_fields = Vec::with_capacity(schema.fields().len() + 1);
    let mut new_cols = Vec::with_capacity(schema.fields().len() + 1);
    let mut replaced = false;

    for (i, field) in schema.fields().iter().enumerate() {
        if field.name() == out_col_name {
            new_fields.push(new_field.clone());
            new_cols.push(new_arr.clone());
            replaced = true;
        } else {
            new_fields.push(field.as_ref().clone());
            new_cols.push(batch.column(i).clone());
        }
    }

    if !replaced {
        new_fields.push(new_field);
        new_cols.push(new_arr);
    }

    Ok(RecordBatch::try_new(Arc::new(Schema::new(new_fields)), new_cols)?)
}
