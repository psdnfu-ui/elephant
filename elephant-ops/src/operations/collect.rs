//! collect — re-shard + 透传 FileSet。

use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_config::config::Step;
use elephant_context::{Context, Dataset};
use crate::operations::common::{get_batches, resolve_alias};
use crate::operations::Operation;

pub struct CollectOp;
impl Operation for CollectOp {
    fn name(&self) -> &'static str { "collect" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "collected");
        let input_name = step.input.as_deref().unwrap_or("");
        let batches: Vec<RecordBatch> = if let Some(fs) = ctx.get_file_set(input_name) {
            fs.read_all()?
        } else {
            let input = ctx.resolve_input(step.input.as_deref())?;
            get_batches(input).to_vec()
        };
        if batches.is_empty() { ctx.store(alias, Dataset::empty()); return Ok(()); }
        let shard_size = ctx.runtime_config().shard_size_mb
            .map(|mb| mb * 1024 / 64).unwrap_or(16000);
        let temp_dir = ctx.step_temp_dir("collect");
        let fs = FileSet::write_shards(&batches, shard_size, &temp_dir, "collect")?;
        ctx.store(alias.clone(), Dataset::Batches(batches));
        ctx.store_file_set(alias, fs);
        Ok(())
    }
}
