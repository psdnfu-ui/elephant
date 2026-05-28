//! rename — 列重命名（Arrow 版本）。

use std::sync::Arc;

use arrow::record_batch::RecordBatch;

use elephant_common::error::PipelineError;
use elephant_config::config::Step;
use elephant_context::{Context, Dataset};

use crate::operations::common::{get_batches, resolve_alias};
use crate::operations::Operation;

pub struct RenameOp;

impl Operation for RenameOp {
    fn name(&self) -> &'static str { "rename" }

    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "renamed");
        let input = ctx.resolve_input(step.input.as_deref())?;
        let batches = get_batches(input);
        let rename_map = step.columns.as_ref().ok_or_else(|| PipelineError::Config("rename: columns 缺失".into()))?;

        let mut result = Vec::new();
        for batch in batches {
            let new_fields: Vec<_> = batch.schema().fields().iter().map(|f| {
                let name = rename_map.get(f.name()).unwrap_or(f.name());
                arrow::datatypes::Field::new(name, f.data_type().clone(), f.is_nullable())
            }).collect();
            let schema = Arc::new(arrow::datatypes::Schema::new(new_fields));
            result.push(RecordBatch::try_new(schema, batch.columns().to_vec())?);
        }

        ctx.store(alias, Dataset::Batches(result));
        Ok(())
    }
}
