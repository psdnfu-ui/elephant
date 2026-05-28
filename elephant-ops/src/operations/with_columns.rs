//! with_columns — 计算列（Arrow 版本，存根）。

use elephant_common::error::PipelineError;
use elephant_config::config::Step;
use elephant_context::{Context, Dataset};

use crate::operations::common::{get_batches, resolve_alias};
use crate::operations::Operation;

pub struct WithColumnsOp;

impl Operation for WithColumnsOp {
    fn name(&self) -> &'static str { "with_columns" }

    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "computed");
        let input = ctx.resolve_input(step.input.as_deref())?;
        let batches = get_batches(input);
        // Simplified: pass through unchanged
        ctx.store(alias, Dataset::Batches(batches.to_vec()));
        Ok(())
    }
}
