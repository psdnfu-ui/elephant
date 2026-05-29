//! collect — re-shard + 透传 FileSet。

use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_config::config::Step;
use elephant_context::{Context, Dataset};
use crate::operations::common::{get_batches, resolve_alias, shard_bytes, shard_rows};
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
        let shard_size = shard_rows(ctx);
        let temp_dir = ctx.step_temp_dir("collect");
        let max_bytes = shard_bytes(ctx);
        let fs = FileSet::write_shards_sized(&batches, shard_size, max_bytes, &temp_dir, "collect", 0)?;
        ctx.store(alias.clone(), Dataset::Batches(batches));
        ctx.store_file_set(alias, fs);
        Ok(())
    }
}
