//! filter — 条件筛选。

use arrow::array::BooleanArray;
use arrow::compute::filter_record_batch;
use elephant_common::error::PipelineError;
use elephant_config::config::{ConditionRule, Step};
use elephant_context::ExecutionContext;
use crate::operations::common::resolve_alias;
use crate::shard::shard_process;
use crate::operations::conditions::eval_cond;
use crate::operations::Operation;

#[derive(Default)]
pub struct FilterOp;
impl Operation for FilterOp {
    fn name(&self) -> &'static str { "filter" }
    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "filtered");
        let conds = step.conditions.clone().ok_or_else(|| PipelineError::Config("filter: conditions 缺失".into()))?;
        shard_process(step, ctx, &alias, move |b| {
            let mask = build_mask(b, &conds)?;
            Ok(filter_record_batch(b, &mask)?)
        }, "filter")
    }
}
fn build_mask(b: &arrow::record_batch::RecordBatch, conds: &[ConditionRule]) -> Result<BooleanArray, PipelineError> {
    let n = b.num_rows();
    let mut mask = BooleanArray::from(vec![true; n]);
    for c in conds {
        let ci = b.schema().index_of(&c.column).map_err(|_| PipelineError::Config(format!("列 '{}' 不存在", c.column)))?;
        mask = arrow::compute::and(&mask, &eval_cond(b.column(ci), &c.op, &c.value, n)?)?;
    }
    Ok(mask)
}
