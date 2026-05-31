//! explode — 按分隔符拆分为多行，扩展其他列。

use arrow::array::Array;
use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;

use super::apply::apply_one_transform;
use super::compile::{CompiledAction, CompiledTransform};
use super::expand::{
    cell_after_pre_actions, finish_row_expand, resolve_string_column, RowExpandBuffer,
};
use super::parallel::{par_expand_rows, RowExpandChunk};

/// 先执行前置动作链，再按分隔符拆分为多行。
pub fn apply_one_transform_with_explode(
    batch: &RecordBatch,
    ct: &CompiledTransform,
) -> Result<RecordBatch, PipelineError> {
    let (_, string_arr) = resolve_string_column(batch, &ct.column)?;

    let pre_actions: Vec<&CompiledAction> = ct
        .actions
        .iter()
        .filter(|a| !matches!(a, CompiledAction::Explode { .. }))
        .collect();
    let explode_action = ct
        .actions
        .iter()
        .find(|a| matches!(a, CompiledAction::Explode { .. }));

    let delimiter = match explode_action {
        Some(CompiledAction::Explode { delimiter }) => delimiter.as_str(),
        _ => return apply_one_transform(batch, ct),
    };

    let num_rows = string_arr.len();
    let (values, row_map) = par_expand_rows(num_rows, |row| {
        let mut chunk = RowExpandChunk::default();
        match cell_after_pre_actions(batch, string_arr, row, &pre_actions) {
            Some(ref s) => {
                let items: Vec<String> = s.split(delimiter).map(str::to_string).collect();
                chunk.push_items(row, &items);
            }
            None => chunk.push_null(row),
        }
        chunk
    });

    let buffer = RowExpandBuffer { values, row_map };

    let out_col_name = ct.alias.as_deref().unwrap_or(&ct.column);
    finish_row_expand(batch, out_col_name, buffer)
}
