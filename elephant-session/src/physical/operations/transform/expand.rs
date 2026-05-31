//! 一行转多行 — 按 row_map 扩展 batch 列。

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, StringArray, UInt64Array};
use arrow::compute::take;
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;

use super::actions::{apply_action, BatchContext};
use super::compile::CompiledAction;

/// 按 row_map 将源 batch 扩展为多行，并写入/替换输出字符串列。
pub fn expand_batch_by_row_map(
    batch: &RecordBatch,
    out_col_name: &str,
    exploded_vals: Vec<Option<String>>,
    row_map: &[usize],
) -> Result<RecordBatch, PipelineError> {
    let schema = batch.schema();
    let new_arr: StringArray = exploded_vals.iter().map(|opt| opt.as_deref()).collect();
    let new_arr: ArrayRef = Arc::new(new_arr);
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
            let expanded = expand_array_by_map(src_arr.as_ref(), row_map);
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

/// 行展开缓冲：values + row_map，供 explode/json_explode 等共用。
#[derive(Debug, Default)]
pub struct RowExpandBuffer {
    pub values: Vec<Option<String>>,
    pub row_map: Vec<usize>,
}

/// 对单行应用 pre-actions 链，得到待展开的字符串值。
pub fn cell_after_pre_actions(
    batch: &RecordBatch,
    string_arr: &StringArray,
    row: usize,
    pre_actions: &[&CompiledAction],
) -> Option<String> {
    let mut val = if string_arr.is_null(row) {
        None
    } else {
        Some(string_arr.value(row).to_string())
    };
    let ctx = BatchContext { batch };
    for action in pre_actions {
        val = apply_action(action, &val, row, &ctx);
    }
    val
}

/// 完成 row_expand：写入输出列并按 row_map 扩展 batch。
pub fn finish_row_expand(
    batch: &RecordBatch,
    out_col_name: &str,
    buffer: RowExpandBuffer,
) -> Result<RecordBatch, PipelineError> {
    expand_batch_by_row_map(batch, out_col_name, buffer.values, &buffer.row_map)
}

/// 按 row_map 扩展 batch 列（优先 Arrow take）。
pub fn expand_array_by_map(arr: &dyn Array, row_map: &[usize]) -> ArrayRef {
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

pub fn resolve_string_column<'a>(
    batch: &'a RecordBatch,
    column: &str,
) -> Result<(usize, &'a StringArray), PipelineError> {
    let schema = batch.schema();
    let col_idx = schema.index_of(column).map_err(|_| {
        let available: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
        PipelineError::Config(format!(
            "列 '{}' 不存在，可用列: [{}]",
            column,
            available.join(", ")
        ))
    })?;
    let arr = batch.column(col_idx);
    let string_arr = arr
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| PipelineError::Config(format!("列 '{column}' 不是字符串类型")))?;
    Ok((col_idx, string_arr))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};

    use super::*;

    #[test]
    fn expand_duplicates_other_columns() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("tag", DataType::Utf8, true),
        ]));
        let batch = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("a,b"), Some("c")])),
            ],
        )
        .unwrap();

        let out = expand_batch_by_row_map(
            &batch,
            "tag",
            vec![
                Some("a".into()),
                Some("b".into()),
                Some("c".into()),
            ],
            &[0, 0, 1],
        )
        .unwrap();

        assert_eq!(out.num_rows(), 3);
        let ids = out
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(ids.value(0), 1);
        assert_eq!(ids.value(1), 1);
        assert_eq!(ids.value(2), 2);
    }
}
