//! sort — 排序。

use elephant_common::error::PipelineError;
use elephant_config::config::Step;
use elephant_context::ExecutionContext;
use crate::operations::common::resolve_alias;
use crate::shard::shard_process;
use crate::operations::Operation;

#[derive(Default)]
pub struct SortOp;
impl Operation for SortOp {
    fn name(&self) -> &'static str { "sort" }
    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "sorted");
        let sc = step.by.as_ref().and_then(|v| v.first()).ok_or_else(|| PipelineError::Config("sort: by 缺失".into()))?;
        let col = sc.column.clone(); let ord = sc.order.clone();
        shard_process(step, ctx, &alias, move |b| ok_batch(b, &col, &ord), "sort")
    }
}
fn ok_batch(b: &arrow::record_batch::RecordBatch, col: &str, ord: &str) -> Result<arrow::record_batch::RecordBatch, PipelineError> {
    let ci = b.schema().index_of(col).map_err(|_| PipelineError::Config(format!("列不存在: {}", col)))?;
    let indices = arrow::compute::sort_to_indices(b.column(ci).as_ref(), Some(arrow::compute::SortOptions { descending: ord=="desc", nulls_first: false }), None).map_err(PipelineError::Arrow)?;
    let mut nc = Vec::new();
    for i in 0..b.num_columns() { nc.push(arrow::compute::take(b.column(i).as_ref(), &indices, None).map_err(PipelineError::Arrow)?); }
    Ok(arrow::record_batch::RecordBatch::try_new(b.schema(), nc)?)
}
