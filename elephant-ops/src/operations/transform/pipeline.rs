//! transforms[] 管道编排 — 按编译后的 transform 序列依次应用到 batch。

use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;

use super::apply::apply_one_transform;
use super::compile::CompiledAction;
use super::compile::CompiledTransform;
use super::explode::apply_one_transform_with_explode;
use super::regex_extract::apply_regex_extract;

/// 按 transforms[] 顺序应用到 batch。
pub fn apply_transforms(
    batch: &RecordBatch,
    compiled: &[CompiledTransform],
) -> Result<RecordBatch, PipelineError> {
    let mut batch = batch.clone();

    for ct in compiled {
        if ct.actions.iter().any(|a| matches!(a, CompiledAction::Explode { .. })) {
            batch = apply_one_transform_with_explode(&batch, ct)?;
            continue;
        }
        if ct
            .actions
            .iter()
            .any(|a| matches!(a, CompiledAction::RegexExtract { .. }))
        {
            batch = apply_regex_extract(&batch, ct)?;
            continue;
        }
        batch = apply_one_transform(&batch, ct)?;
    }

    Ok(batch)
}
