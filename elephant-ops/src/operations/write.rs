//! write — merge FileSet → 输出文件。

use std::sync::Arc;

use elephant_common::error::PipelineError;
use elephant_config::config::Step;
use elephant_context::{Dataset, ExecutionContext};

use crate::operations::common::{get_batches, resolve_alias};
use crate::operations::Operation;

#[derive(Default)]
pub struct WriteOp;
impl Operation for WriteOp {
    fn name(&self) -> &'static str { "write" }
    fn execute(&self, step: &Step, ctx: &mut dyn ExecutionContext) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "out");
        let input_name = step.input.as_deref().unwrap_or("");
        let batches = if let Some(fs) = ctx.get_file_set(input_name) {
            fs.read_all()?
        } else {
            let input = ctx.resolve_input(step.input.as_deref())?;
            get_batches(input).to_vec()
        };
        if let Some(ref target) = step.target {
            let path = std::path::Path::new(&target.path);
            let schema = batches
                .first()
                .map(|b| b.schema())
                .unwrap_or_else(|| Arc::new(arrow::datatypes::Schema::empty()));
            let writer_type = if path.extension().and_then(|e| e.to_str()).map(|e| e.eq_ignore_ascii_case("parquet")).unwrap_or(false) {
                "parquet"
            } else {
                "csv"
            };
            if let Some(writer) = ctx.io_registry().get_writer(writer_type) {
                writer.write(target, &batches, schema.as_ref())?;
            } else {
                return Err(PipelineError::Config(format!("未注册的 writer: {writer_type}")));
            }
        }
        ctx.store(alias.clone(), Dataset::empty());
        Ok(())
    }
}
