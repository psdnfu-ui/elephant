//! sort — 排序 + shard 透传。

use elephant_common::error::PipelineError;
use elephant_common::FileSet;
use elephant_config::config::Step;
use elephant_context::{Context, Dataset};
use crate::operations::common::{get_batches, resolve_alias};
use crate::operations::Operation;

pub struct SortOp;
impl Operation for SortOp {
    fn name(&self) -> &'static str { "sort" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "sorted");
        let sc = step.by.as_ref().and_then(|v| v.first()).ok_or_else(|| PipelineError::Config("sort: by 缺失".into()))?;
        let input_name = step.input.as_deref().unwrap_or("");
        let col = sc.column.clone(); let ord = sc.order.clone();
        let result: Vec<_> = if let Some(fs) = ctx.get_file_set(input_name) {
            fs.par_process(move |batch| sort_batch(batch, &col, &ord))?
        } else {
            let input = ctx.resolve_input(step.input.as_deref())?;
            get_batches(input).iter().map(|b| sort_batch(b, &col, &ord)).collect::<Result<Vec<arrow::record_batch::RecordBatch>, PipelineError>>()?
        };
        ctx.store(alias.clone(), Dataset::Batches(result.clone()));
        if !result.is_empty() && ctx.get_file_set(input_name).is_some() {
            let sz = ctx.runtime_config().shard_size_mb.map(|mb| mb*1024/64).unwrap_or(16000);
            let t = ctx.step_temp_dir("sort");
            let fs = FileSet::write_shards(&result, sz, &t, "sort")?;
            ctx.store_file_set(alias, fs);
        }
        Ok(())
    }
}
fn sort_batch(b: &arrow::record_batch::RecordBatch, col: &str, ord: &str) -> Result<arrow::record_batch::RecordBatch, PipelineError> {
    let ci = b.schema().index_of(col).map_err(|_| PipelineError::Config(format!("列不存在: {}", col)))?;
    let indices = arrow::compute::sort_to_indices(b.column(ci).as_ref(), Some(arrow::compute::SortOptions { descending: ord=="desc", nulls_first: false }), None).map_err(|e| PipelineError::Arrow(e))?;
    let mut nc = Vec::new();
    for i in 0..b.num_columns() { nc.push(arrow::compute::take(b.column(i).as_ref(), &indices, None).map_err(|e| PipelineError::Arrow(e))?); }
    Ok(arrow::record_batch::RecordBatch::try_new(b.schema(), nc)?)
}
