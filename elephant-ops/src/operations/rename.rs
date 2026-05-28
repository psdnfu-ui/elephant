//! rename — 列重命名 + shard 透传。

use std::sync::Arc;
use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_config::config::Step;
use elephant_context::{Context, Dataset};
use crate::operations::common::{get_batches, resolve_alias};
use crate::operations::Operation;

pub struct RenameOp;
impl Operation for RenameOp {
    fn name(&self) -> &'static str { "rename" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "renamed");
        let rename_map = step.columns.as_ref().ok_or_else(|| PipelineError::Config("rename: columns 缺失".into()))?;
        let input_name = step.input.as_deref().unwrap_or("");
        let rm: Vec<(String, String)> = rename_map.iter().map(|(k,v)| (k.clone(), v.clone())).collect();

        let result: Vec<RecordBatch> = if let Some(fs) = ctx.get_file_set(input_name) {
            fs.par_process(move |b| rename_one(b, &rm))?
        } else {
            let input = ctx.resolve_input(step.input.as_deref())?;
            get_batches(input).iter().map(|b| rename_one(b, &rm)).collect::<Result<Vec<arrow::record_batch::RecordBatch>, PipelineError>>()?
        };

        ctx.store(alias.clone(), Dataset::Batches(result.clone()));
        if !result.is_empty() && ctx.get_file_set(input_name).is_some() {
            let sz = ctx.runtime_config().shard_size_mb.map(|mb| mb*1024/64).unwrap_or(16000);
            let t = ctx.step_temp_dir("rename");
            let fs = FileSet::write_shards(&result, sz, &t, "rename")?;
            ctx.store_file_set(alias, fs);
        }
        Ok(())
    }
}
fn rename_one(batch: &RecordBatch, rm: &[(String, String)]) -> Result<RecordBatch, PipelineError> {
    let new_fields: Vec<_> = batch.schema().fields().iter().map(|f| {
        let name = rm.iter().find(|(k,_)| k==f.name()).map(|(_,v)| v.as_str()).unwrap_or(f.name());
        arrow::datatypes::Field::new(name, f.data_type().clone(), f.is_nullable())
    }).collect();
    let schema = Arc::new(arrow::datatypes::Schema::new(new_fields));
    Ok(RecordBatch::try_new(schema, batch.columns().to_vec())?)
}
