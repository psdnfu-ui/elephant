//! union — 纵向合并 + re-shard 透传。

use arrow::compute::concat_batches;
use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_config::config::Step;
use elephant_context::{Dataset, ExecutionContext};
use crate::operations::common::{get_batches, resolve_alias, shard_bytes, shard_rows};
use crate::operations::Operation;

#[derive(Default)]
pub struct UnionOp;
impl Operation for UnionOp {
    fn name(&self) -> &'static str { "union" }
    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "union");
        let mut all_batches: Vec<arrow::record_batch::RecordBatch> = Vec::new();

        // 读取输入数据
        if let Some(input_name) = &step.input {
            if let Some(fs) = ctx.get_file_set(input_name) {
                all_batches.extend(fs.read_all()?);
            } else if let Ok(ds) = ctx.get(input_name) {
                all_batches.extend(get_batches(ds).to_vec());
            }
        }
        if let Some(inputs) = &step.inputs {
            for name in inputs {
                if let Some(fs) = ctx.get_file_set(name) {
                    all_batches.extend(fs.read_all()?);
                } else if let Ok(ds) = ctx.get(name) {
                    all_batches.extend(get_batches(ds).to_vec());
                }
            }
        }

        if all_batches.is_empty() {
            ctx.store(alias, Dataset::empty());
            return Ok(());
        }

        let schema = all_batches[0].schema();
        let merged = concat_batches(&schema, &all_batches)?;

        // re-shard: 重新分片 + 透传
        let sz = shard_rows(ctx);
        let mb = shard_bytes(ctx);
        let t = ctx.step_temp_dir("union");
        let fs = FileSet::write_shards_sized(std::slice::from_ref(&merged), sz, mb, &t, "union", 0)?;

        ctx.store(alias.clone(), Dataset::Batches(vec![merged]));
        if !fs.is_empty() { ctx.store_file_set(alias.clone(), fs); }
        Ok(())
    }
}
