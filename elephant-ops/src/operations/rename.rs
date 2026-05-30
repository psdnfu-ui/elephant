//! rename — 列重命名。

use std::sync::Arc;
use elephant_common::error::PipelineError;
use elephant_config::config::Step;
use elephant_context::ExecutionContext;
use crate::operations::common::resolve_alias;
use crate::shard::shard_process;
use crate::operations::Operation;

#[derive(Default)]
pub struct RenameOp;
impl Operation for RenameOp {
    fn name(&self) -> &'static str { "rename" }
    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "renamed");
        let rm = step.columns.clone().ok_or_else(|| PipelineError::Config("rename: columns 缺失".into()))?;
        let map: Vec<(String, String)> = rm.iter().map(|(k,v)| (k.clone(), v.clone())).collect();
        shard_process(step, ctx, &alias, move |b| rename_one(b, &map), "rename")
    }
}
fn rename_one(b: &arrow::record_batch::RecordBatch, rm: &[(String, String)]) -> Result<arrow::record_batch::RecordBatch, PipelineError> {
    let nf: Vec<_> = b.schema().fields().iter().map(|f| {
        let name = rm.iter().find(|(k,_)| k==f.name()).map(|(_,v)| v.as_str()).unwrap_or(f.name());
        arrow::datatypes::Field::new(name, f.data_type().clone(), f.is_nullable())
    }).collect();
    Ok(arrow::record_batch::RecordBatch::try_new(Arc::new(arrow::datatypes::Schema::new(nf)), b.columns().to_vec())?)
}
