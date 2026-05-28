//! union — 纵向合并多数据集（Arrow 版本）。

use arrow::compute::concat_batches;
use elephant_common::error::PipelineError;
use elephant_config::config::Step;
use elephant_context::{Context, Dataset};

use crate::operations::common::{get_batches, resolve_alias};
use crate::operations::Operation;

pub struct UnionOp;

impl Operation for UnionOp {
    fn name(&self) -> &'static str { "union" }

    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "union");
        let mut all_batches: Vec<arrow::record_batch::RecordBatch> = Vec::new();

        if let Some(input_name) = &step.input {
            let ds = ctx.get(input_name)?;
            all_batches.extend(get_batches(ds).to_vec());
        }
        if let Some(inputs) = &step.inputs {
            for dataset_name in inputs {
                if let Ok(ds) = ctx.get(dataset_name) {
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
        ctx.store(alias, Dataset::Batches(vec![merged]));
        Ok(())
    }
}
