//! regex_explode — 正则全匹配展开为多行。

use arrow::array::Array;
use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;

use super::actions::{apply_action, BatchContext};
use super::compile::{CompiledAction, CompiledTransform};
use super::expand::{expand_batch_by_row_map, resolve_string_column};
use super::parallel::{par_expand_rows, RowExpandChunk};

pub fn apply_regex_explode(
    batch: &RecordBatch,
    ct: &CompiledTransform,
) -> Result<RecordBatch, PipelineError> {
    let (_, string_arr) = resolve_string_column(batch, &ct.column)?;

    let pre_actions: Vec<&CompiledAction> = ct
        .actions
        .iter()
        .filter(|a| !matches!(a, CompiledAction::RegexExplode { .. }))
        .collect();
    let (pattern, group_index) = ct
        .actions
        .iter()
        .find_map(|a| match a {
            CompiledAction::RegexExplode {
                pattern,
                group_index,
            } => Some((pattern, *group_index)),
            _ => None,
        })
        .ok_or_else(|| PipelineError::Config("regex_explode 动作未找到".into()))?;

    let ctx = BatchContext { batch };
    let num_rows = string_arr.len();

    let (exploded_vals, row_map) = par_expand_rows(num_rows, |row| {
        let mut chunk = RowExpandChunk::default();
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
                let mut any = false;
                for caps in pattern.captures_iter(s) {
                    any = true;
                    let piece = caps
                        .get(group_index)
                        .map(|m| m.as_str().to_string())
                        .or_else(|| caps.get(0).map(|m| m.as_str().to_string()));
                    chunk.values.push(piece);
                    chunk.row_map.push(row);
                }
                if !any {
                    chunk.push_null(row);
                }
            }
            None => chunk.push_null(row),
        }
        chunk
    });

    let out_col_name = ct.alias.as_deref().unwrap_or(&ct.column);
    expand_batch_by_row_map(batch, out_col_name, exploded_vals, &row_map)
}
