//! 列级批量 transform 实现。

use std::sync::Arc;

use arrow::array::{Array, StringArray};
use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;

use crate::physical::operations::common::merge_string_column;

use super::compile::CompiledAction;
use super::parallel::should_parallel_rows;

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

fn apply_vector_action(action: &CompiledAction, values: Vec<Option<String>>) -> Vec<Option<String>> {
    if should_parallel_rows(values.len()) {
        return apply_vector_action_parallel(action, values);
    }
    apply_vector_action_sequential(action, values)
}

fn apply_vector_action_sequential(action: &CompiledAction, mut values: Vec<Option<String>>) -> Vec<Option<String>> {
    apply_vector_action_inner(action, &mut values);
    values
}

fn apply_vector_action_parallel(action: &CompiledAction, mut values: Vec<Option<String>>) -> Vec<Option<String>> {
    use rayon::prelude::*;
    values.par_iter_mut().for_each(|slot| {
        if let Some(s) = slot.as_mut() {
            apply_vector_action_on_string(action, s);
        }
    });
    values
}

fn apply_vector_action_inner(action: &CompiledAction, values: &mut [Option<String>]) {
    for slot in values.iter_mut() {
        if let Some(s) = slot.as_mut() {
            apply_vector_action_on_string(action, s);
        }
    }
}

fn apply_vector_action_on_string(action: &CompiledAction, s: &mut String) {
    match action {
        CompiledAction::Uppercase => *s = s.to_uppercase(),
        CompiledAction::Lowercase => *s = s.to_lowercase(),
        CompiledAction::Trim => *s = s.trim().to_string(),
        CompiledAction::Md5 => {
            let hash = md5::compute(s.as_bytes());
            *s = format!("{hash:x}");
        }
        CompiledAction::Sha256 => {
            use sha2::Digest;
            let hash = sha2::Sha256::digest(s.as_bytes());
            *s = format!("{hash:x}");
        }
        CompiledAction::Replace { pattern, replacement } => {
            *s = pattern.replace_all(s.as_str(), replacement.as_str()).into_owned();
        }
        CompiledAction::Substring { start, end } => {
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
        _ => {}
    }
}
