//! fill_null — 空值填充（Arrow 版本，存根）。

use elephant_common::error::PipelineError;
use elephant_config::config::Step;
use elephant_context::{Context, Dataset};

use crate::operations::common::{get_batches, resolve_alias};
use crate::operations::Operation;

pub struct FillNullOp;

impl Operation for FillNullOp {
    fn name(&self) -> &'static str { "fill_null" }

    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "filled");
        let input = ctx.resolve_input(step.input.as_deref())?;
        let batches = get_batches(input);
        // Simplified: pass through unchanged
        ctx.store(alias, Dataset::Batches(batches.to_vec()));
        Ok(())
    }
}
