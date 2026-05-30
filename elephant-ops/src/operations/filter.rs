//! filter — 条件筛选。

use arrow::array::BooleanArray;
use arrow::compute::filter_record_batch;
use arrow::record_batch::RecordBatch;
use elephant_common::error::PipelineError;
use elephant_config::config::{ConditionRule, Step};
use elephant_context::ExecutionContext;

use crate::operations::common::{resolve_alias, store_shard_map_output};
use crate::operations::conditions::eval_cond;
use crate::operations::Operation;
use crate::shard::{shard_map, MapConfig};

#[derive(Default)]
pub struct FilterOp;

impl Operation for FilterOp {
    fn name(&self) -> &'static str {
        "filter"
    }

    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "filtered");
        let conds = step
            .conditions
            .clone()
            .ok_or_else(|| PipelineError::Config("filter: conditions 缺失".into()))?;
        let input_name = step.input.as_deref().unwrap_or("");
        let prefix = format!("filter_{alias}");
        let out_fs = shard_map(
            step,
            ctx,
            input_name,
            "filter",
            &prefix,
            MapConfig::byte_budget(),
            move |batch| {
                let mask = build_mask(&batch, &conds)?;
                Ok(filter_record_batch(&batch, &mask)?)
            },
        )?;
        store_shard_map_output(ctx, &alias, out_fs)
    }
}

fn build_mask(b: &RecordBatch, conds: &[ConditionRule]) -> Result<BooleanArray, PipelineError> {
    let n = b.num_rows();
    let mut mask = BooleanArray::from(vec![true; n]);
    for c in conds {
        let ci = b
            .schema()
            .index_of(&c.column)
            .map_err(|_| PipelineError::Config(format!("列 '{}' 不存在", c.column)))?;
        mask = arrow::compute::and(
            &mask,
            &eval_cond(b.column(ci), &c.op, &c.value, n)?,
        )?;
    }
    Ok(mask)
}
