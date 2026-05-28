//! sort — 排序（shard par_iter）。

use elephant_common::error::PipelineError;
use elephant_config::config::Step;
use elephant_context::{Context, Dataset};

use crate::operations::common::{get_batches, resolve_alias};
use crate::operations::Operation;

pub struct SortOp;

impl Operation for SortOp {
    fn name(&self) -> &'static str { "sort" }

    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "sorted");
        let sort_cols = step.by.as_ref().ok_or_else(|| PipelineError::Config("sort: by 缺失".into()))?;
        let sc = &sort_cols[0];

        let result = if let Some(ref fs) = ctx.files() {
            fs.par_process(move |batch| {
                let col_idx = batch.schema().index_of(&sc.column)
                    .map_err(|_| PipelineError::Config(format!("列不存在: {}", sc.column)))?;
                let col = batch.column(col_idx);
                let indices = arrow::compute::sort_to_indices(
                    col.as_ref(),
                    Some(arrow::compute::SortOptions { descending: sc.order == "desc", nulls_first: false }),
                    None,
                ).map_err(|e| PipelineError::Arrow(e))?;
                let mut new_cols = Vec::new();
                for i in 0..batch.num_columns() {
                    new_cols.push(arrow::compute::take(batch.column(i).as_ref(), &indices, None).map_err(|e| PipelineError::Arrow(e))?);
                }
                Ok(arrow::record_batch::RecordBatch::try_new(batch.schema(), new_cols)?)
            })?
        } else {
            let input = ctx.resolve_input(step.input.as_deref())?;
            get_batches(input).iter().map(|batch| {
                let col_idx = batch.schema().index_of(&sc.column)
                    .map_err(|_| PipelineError::Config(format!("列不存在: {}", sc.column)))?;
                let col = batch.column(col_idx);
                let indices = arrow::compute::sort_to_indices(
                    col.as_ref(),
                    Some(arrow::compute::SortOptions { descending: sc.order == "desc", nulls_first: false }),
                    None,
                ).map_err(|e| PipelineError::Arrow(e))?;
                let mut new_cols = Vec::new();
                for i in 0..batch.num_columns() {
                    new_cols.push(arrow::compute::take(batch.column(i).as_ref(), &indices, None).map_err(|e| PipelineError::Arrow(e))?);
                }
                Ok(arrow::record_batch::RecordBatch::try_new(batch.schema(), new_cols)?)
            }).collect::<Result<Vec<_>, _>>()?
        };

        ctx.store(alias, Dataset::Batches(result));
        Ok(())
    }
}
