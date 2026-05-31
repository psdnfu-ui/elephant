//! rename — 列重命名。

use std::sync::Arc;

use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::config::Step;
use crate::runtime::ExecutionContext;

use crate::physical::operations::common::{resolve_alias, store_shard_map_output};
use crate::physical::operations::Operation;
use crate::physical::shard::{shard_map, MapConfig};

#[derive(Default)]
pub struct RenameOp;

impl Operation for RenameOp {
    fn name(&self) -> &'static str {
        "rename"
    }

    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "renamed");
        let rm = step
            .columns
            .clone()
            .ok_or_else(|| PipelineError::Config("rename: columns 缺失".into()))?;
        let map: Vec<(String, String)> = rm.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
        let input_name = step.input.as_deref().unwrap_or("");
        let prefix = format!("rename_{alias}");
        let out_fs = shard_map(
            step,
            ctx,
            input_name,
            "rename",
            &prefix,
            MapConfig::preserve_layout(),
            move |batch| rename_one(&batch, &map),
        )?;
        store_shard_map_output(ctx, &alias, out_fs)
    }
}

fn rename_one(b: &RecordBatch, rm: &[(String, String)]) -> Result<RecordBatch, PipelineError> {
    let nf: Vec<_> = b
        .schema()
        .fields()
        .iter()
        .map(|f| {
            let name = rm
                .iter()
                .find(|(k, _)| k == f.name())
                .map(|(_, v)| v.as_str())
                .unwrap_or(f.name());
            arrow::datatypes::Field::new(name, f.data_type().clone(), f.is_nullable())
        })
        .collect();
    Ok(RecordBatch::try_new(
        Arc::new(arrow::datatypes::Schema::new(nf)),
        b.columns().to_vec(),
    )?)
}
