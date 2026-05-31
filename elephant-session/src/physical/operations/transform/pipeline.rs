//! transforms[] 管道编排 — 按编译后的 transform 序列依次应用到 batch。

use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;

use super::apply::apply_one_transform;
use super::compile::{CompiledTransform, TransformKind};
use super::explode::apply_one_transform_with_explode;
use super::json::{apply_json_explode, apply_json_extract};
use super::regex_explode::apply_regex_explode;
use super::regex_extract::apply_regex_extract;
use super::regex_replace::apply_regex_replace;
use super::xml::{apply_xml_explode, apply_xml_extract};

/// 按 transforms[] 顺序应用到 batch。
pub fn apply_transforms(
    batch: &RecordBatch,
    compiled: &[CompiledTransform],
) -> Result<RecordBatch, PipelineError> {
    let mut batch = batch.clone();

    for ct in compiled {
        batch = apply_one_compiled(&batch, ct)?;
    }

    Ok(batch)
}

fn apply_one_compiled(
    batch: &RecordBatch,
    ct: &CompiledTransform,
) -> Result<RecordBatch, PipelineError> {
    match ct.kind {
        TransformKind::JsonExplode => apply_json_explode(batch, ct),
        TransformKind::XmlExplode => apply_xml_explode(batch, ct),
        TransformKind::RegexExplode => apply_regex_explode(batch, ct),
        TransformKind::Explode => apply_one_transform_with_explode(batch, ct),
        TransformKind::RegexExtract => apply_regex_extract(batch, ct),
        TransformKind::RegexReplace => apply_regex_replace(batch, ct),
        TransformKind::JsonExtract => apply_json_extract(batch, ct),
        TransformKind::XmlExtract => apply_xml_extract(batch, ct),
        TransformKind::Scalar => apply_one_transform(batch, ct),
    }
}
