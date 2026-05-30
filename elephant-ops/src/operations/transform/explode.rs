//! explode — 按分隔符拆分为多行，扩展其他列。

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, StringArray, UInt64Array};
use arrow::compute::take;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;

use super::actions::{apply_action, BatchContext};
use super::apply::apply_one_transform;
use super::compile::{CompiledAction, CompiledTransform};

/// apply_one_transform_with_explode: 先执行前置动作链，再按分隔符拆分为多行。
pub fn apply_one_transform_with_explode(
    batch: &RecordBatch,
    ct: &CompiledTransform,
) -> Result<RecordBatch, PipelineError> {
    let schema = batch.schema();
    let col_idx = schema.index_of(&ct.column)
        .map_err(|_| {
            let available: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
            PipelineError::Config(format!(
                "列 '{}' 不存在，可用列: [{}]",
                ct.column, available.join(", ")
            ))
        })?;

    let arr = batch.column(col_idx);
    let string_arr = arr.as_any().downcast_ref::<StringArray>()
        .ok_or_else(|| PipelineError::Config(format!("列 '{}' 不是字符串类型", ct.column)))?;

    let pre_actions: Vec<&CompiledAction> = ct.actions.iter()
        .filter(|a| !matches!(a, CompiledAction::Explode { .. }))
        .collect();
    let explode_action = ct.actions.iter()
        .find(|a| matches!(a, CompiledAction::Explode { .. }));

    let ctx = BatchContext { batch };

    let delimiter = match explode_action {
        Some(CompiledAction::Explode { delimiter }) => delimiter.as_str(),
        _ => return apply_one_transform(batch, ct),
    };

    let mut exploded_vals: Vec<Option<String>> = Vec::new();
    let mut row_map: Vec<usize> = Vec::new();

    for row in 0..string_arr.len() {
        let mut val = if string_arr.is_null(row) {
            None
        } else {
            Some(string_arr.value(row).to_string())
        };

        for action in &pre_actions {
            val = apply_action(action, &val, row, &ctx);
        }

        match val {
            Some(ref s) => {
                let parts: Vec<&str> = s.split(delimiter).collect();
                if parts.is_empty() {
                    exploded_vals.push(None);
                    row_map.push(row);
                } else {
                    for part in parts {
                        exploded_vals.push(Some(part.to_string()));
                        row_map.push(row);
                    }
                }
            }
            None => {
                exploded_vals.push(None);
                row_map.push(row);
            }
        }
    }

    let new_arr: StringArray = exploded_vals.iter()
        .map(|opt| opt.as_deref())
        .collect();
    let new_arr: ArrayRef = Arc::new(new_arr);

    let out_col_name = ct.alias.as_deref().unwrap_or(&ct.column);
    let new_field = Field::new(out_col_name, DataType::Utf8, true);

    let mut new_fields: Vec<Field> = Vec::with_capacity(schema.fields().len() + 1);
    let mut new_cols: Vec<ArrayRef> = Vec::with_capacity(schema.fields().len() + 1);
    let mut replaced = false;

    for (i, field) in schema.fields().iter().enumerate() {
        if field.name() == out_col_name {
            new_fields.push(new_field.clone());
            new_cols.push(new_arr.clone());
            replaced = true;
        } else {
            let src_arr = batch.column(i);
            let expanded = expand_array_by_map(src_arr.as_ref(), &row_map);
            new_fields.push(field.as_ref().clone());
            new_cols.push(expanded);
        }
    }

    if !replaced {
        new_fields.push(new_field);
        new_cols.push(new_arr);
    }

    let new_schema = Arc::new(Schema::new(new_fields));
    Ok(RecordBatch::try_new(new_schema, new_cols)?)
}

/// 按 row_map 扩展数组（优先 Arrow take）。
fn expand_array_by_map(arr: &dyn Array, row_map: &[usize]) -> ArrayRef {
    let idx_arr = UInt64Array::from(row_map.iter().map(|&r| r as u64).collect::<Vec<_>>());
    take(arr, &idx_arr, None)
        .map(|a| a as ArrayRef)
        .unwrap_or_else(|_| fallback_expand(arr, row_map))
}

fn fallback_expand(arr: &dyn Array, row_map: &[usize]) -> ArrayRef {
    if let Some(sa) = arr.as_any().downcast_ref::<StringArray>() {
        let expanded: StringArray = row_map
            .iter()
            .map(|&r| if sa.is_null(r) { None } else { Some(sa.value(r)) })
            .collect();
        Arc::new(expanded)
    } else {
        let expanded: StringArray = row_map
            .iter()
            .map(|&r| if arr.is_null(r) { None } else { Some("") })
            .collect();
        Arc::new(expanded)
    }
}
