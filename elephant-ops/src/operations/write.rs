//! write — merge FileSet → 输出文件。

use std::fs;
use std::sync::Arc;
use arrow::csv::WriterBuilder;
use parquet::arrow::ArrowWriter;
use elephant_common::error::PipelineError;
use elephant_config::config::Step;
use elephant_context::{Context, Dataset};
use crate::operations::common::{get_batches, resolve_alias, shard_rows};
use crate::operations::Operation;

pub struct WriteOp;
impl Operation for WriteOp {
    fn name(&self) -> &'static str { "write" }
    fn execute(&self, step: &Step, ctx: &mut Context) -> Result<(), PipelineError> {
        let alias = resolve_alias(step, "out");
        let input_name = step.input.as_deref().unwrap_or("");
        let batches = if let Some(fs) = ctx.get_file_set(input_name) {
            fs.read_all()?
        } else {
            let input = ctx.resolve_input(step.input.as_deref())?;
            get_batches(input).to_vec()
        };
        if let Some(ref target) = step.target {
            let path = &target.path;
            if let Some(parent) = std::path::Path::new(path).parent() { fs::create_dir_all(parent)?; }
            if path.ends_with(".parquet") {
                let file = fs::File::create(path)?;
                let s = batches.first().map(|b| b.schema()).unwrap_or_else(|| Arc::new(arrow::datatypes::Schema::empty()));
                let mut w = ArrowWriter::try_new(file, s, None)?;
                for b in &batches { w.write(b)?; }
                w.close()?;
            } else {
                let file = fs::File::create(path)?;
                let mut w = WriterBuilder::new().build(file);
                for b in &batches { w.write(b)?; }
            }
        }
        ctx.store(alias, Dataset::empty());
        Ok(())
    }
}
